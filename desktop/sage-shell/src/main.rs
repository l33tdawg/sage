#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

#[cfg(target_os = "macos")]
mod backup;
mod control;
mod reopen;
mod restart;
#[cfg(target_os = "macos")]
mod startup;
#[cfg(target_os = "macos")]
mod upgrade_handoff;
#[cfg(target_os = "macos")]
mod webview_network;
mod window;

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};
#[cfg(not(target_os = "macos"))]
use tauri::WebviewWindowBuilder;
use tauri::{Manager, WebviewUrl};
use tauri_plugin_deep_link::DeepLinkExt;
use url::Url;

const MAX_PENDING_ROUTES: usize = 32;
const MAX_ROUTE_BYTES: usize = 2_048;
const SHELL_STARTUP_CHALLENGE_ENV: &str = "SAGE_SHELL_STARTUP_CHALLENGE";
const DAEMON_ALREADY_RUNNING_EXIT_CODE: i32 = 73;
const PRODUCTION_BUNDLE_IDENTIFIER: &str = "com.sage.brain";
const EXISTING_LOCK_INCOMPATIBLE_TIMEOUT: Duration = Duration::from_secs(5);
#[cfg(target_os = "macos")]
const INSTALL_OFFLINE_PACK_MENU_ID: &str = "install-offline-model-pack";
#[cfg(target_os = "macos")]
const SAVE_FULL_BACKUP_MENU_ID: &str = "save-full-backup";

#[cfg(all(test, unix))]
static TEST_EXEC_FIXTURE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(all(test, unix))]
fn lock_test_exec_fixture() -> std::sync::MutexGuard<'static, ()> {
    // A sibling test thread that forks while this thread is writing an
    // executable fixture can inherit the write descriptor until it execs.
    // Serialize fixture writes and test process launches to avoid ETXTBSY.
    TEST_EXEC_FIXTURE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
enum ShellMenuRequest {
    SaveFullBackup(PathBuf),
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
struct ShellMenuState {
    sender: Mutex<mpsc::Sender<ShellMenuRequest>>,
}

struct InstanceGuardState {
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    guard: Mutex<Option<reopen::InstanceGuard>>,
}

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
    SlowStart,
    DashboardDelayed,
    Locked,
    Draining,
    Failed,
    Unavailable,
    Retrying,
    Exhausted,
    VersionMismatch,
    Incompatible,
}

impl RecoveryView {
    fn fragment(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::SlowStart => "slow-start",
            Self::DashboardDelayed => "dashboard-delayed",
            Self::Locked => "locked",
            Self::Draining => "draining",
            Self::Failed => "failed",
            Self::Unavailable => "unavailable",
            Self::Retrying => "retrying",
            Self::Exhausted => "exhausted",
            Self::VersionMismatch => "version-mismatch",
            Self::Incompatible => "incompatible",
        }
    }
}

#[derive(Default)]
enum DashboardLoad {
    #[default]
    Idle,
    Opening(Instant),
    AwaitingRetry,
}

#[derive(Default)]
struct ShellSession {
    dashboard: DashboardLoad,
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
    attach_existing_since: Option<Instant>,
}

impl LaunchAttempt {
    fn observe_exit(&mut self) -> Result<(), String> {
        let Some(child) = self.child.as_mut() else {
            return Ok(());
        };
        match child.try_wait().map_err(|error| error.to_string())? {
            Some(status) => {
                self.attach_existing = allows_existing_attachment_exit_code(status.code());
                if self.attach_existing {
                    self.attach_existing_since.get_or_insert_with(Instant::now);
                }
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

    fn existing_lock_without_control(&self, now: Instant) -> bool {
        self.attach_existing
            && self.attach_existing_since.is_some_and(|since| {
                now.saturating_duration_since(since) >= EXISTING_LOCK_INCOMPATIBLE_TIMEOUT
            })
    }
}

fn allows_existing_attachment_exit_code(code: Option<i32>) -> bool {
    code == Some(DAEMON_ALREADY_RUNNING_EXIT_CODE)
}

fn early_sage_home() -> PathBuf {
    resolve_sage_home(std::env::var_os("SAGE_HOME").map(PathBuf::from), || {
        #[cfg(windows)]
        {
            std::env::var_os("USERPROFILE")
                .or_else(|| std::env::var_os("HOME"))
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."))
        }
        #[cfg(not(windows))]
        {
            std::env::var_os("HOME")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."))
        }
    })
}

fn main() {
    let initial_route = route_from_args(std::env::args());
    let early_home = early_sage_home();
    if reopen::try_handoff(&early_home, initial_route.as_deref()) {
        return;
    }

    let context = tauri::generate_context!();
    #[cfg(target_os = "macos")]
    let launch_identity = upgrade_handoff::LaunchIdentity::capture();

    // On Mac, native Help covers WebKit's initial document. Wait for the
    // supervisor to request a specific recovery state or a pinned dashboard.
    // Other platforms already display Starting in the initial document.
    let session = Arc::new(Mutex::new(ShellSession {
        #[cfg(not(target_os = "macos"))]
        recovery_view: Some(RecoveryView::Starting),
        ..ShellSession::default()
    }));
    if let Some(route) = initial_route {
        enqueue_route(&session, route);
    }

    let (menu_tx, menu_rx) = mpsc::channel();
    let builder = tauri::Builder::default()
        .manage(ShellMenuState {
            sender: Mutex::new(menu_tx),
        })
        .plugin(tauri_plugin_deep_link::init());
    #[cfg(target_os = "macos")]
    let builder = builder
        // Tauri builds the default menu before the single-instance handoff runs.
        // Only the process that owns the window needs to initialize it.
        .enable_macos_default_menu(false)
        .on_menu_event(handle_menu_event);
    builder
        .setup({
            let session = Arc::clone(&session);
            move |app| {
                let reopen_session = Arc::clone(&session);
                let reopen_handle = app.handle().clone();
                match reopen::acquire_and_listen(&early_home, move |route| {
                    if let Some(route) = route.filter(|r| valid_route(r)) {
                        enqueue_route(&reopen_session, route);
                    }
                    focus_main_window(&reopen_handle);
                }) {
                    Ok(Some(guard)) => {
                        app.manage(InstanceGuardState {
                            guard: Mutex::new(Some(guard)),
                        });
                    }
                    Ok(None) => {
                        // Another primary won the race between try_handoff and lock.
                        let _ = reopen::try_handoff(
                            &early_home,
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
                // SSCP negotiation and daemon launch are control-plane work. Keep
                // them independent of WebView construction: on Windows the
                // renderer can transiently stall during initialization, but that
                // must not prevent the verified daemon from starting or exposing
                // its status pipe.
                let app_handle = app.handle().clone();
                let supervisor_session = Arc::clone(&session);
                let (supervisor_started, supervisor_ready) = mpsc::sync_channel(1);
                let supervisor = thread::spawn(move || {
                    supervise(
                        app_handle.clone(),
                        sage_home(&app_handle),
                        supervisor_session,
                        Some(supervisor_started),
                        menu_rx,
                        #[cfg(target_os = "macos")]
                        launch_identity,
                    )
                });
                supervisor_ready
                    .recv_timeout(Duration::from_secs(5))
                    .map_err(|error| {
                        std::io::Error::other(format!(
                            "native-shell control plane did not initialize: {error}"
                        ))
                    })?;

                let deep_session = Arc::clone(&session);
                let deep_handle = app.handle().clone();
                if let Ok(Some(urls)) = app.deep_link().get_current() {
                    enqueue_open_urls(&deep_session, urls);
                }
                app.deep_link().on_open_url(move |event| {
                    enqueue_open_urls(&deep_session, event.urls());
                    focus_main_window(&deep_handle);
                });

                #[cfg(target_os = "macos")]
                {
                    let frame = window::startup(app)?;
                    startup::show(&frame)?;
                    let state = Arc::clone(&session);
                    startup::defer(app.handle(), supervisor.thread().clone(), move |frame| {
                        build_dashboard(state, frame)
                    });
                    app.set_menu(build_app_menu(app.handle())?)?;
                }
                #[cfg(not(target_os = "macos"))]
                build_dashboard(app.handle(), session)?;

                // A status may have arrived before the window existed.
                supervisor.thread().unpark();
                Ok(())
            }
        })
        // Leave a normal main-window close to Tauri/Wry's native lifecycle.
        // CloseRequested first permits Windows to destroy WebView2; the
        // resulting last-window Destroyed event then exits the event loop.
        // Calling AppHandle::exit from CloseRequested races that teardown and
        // can leave the installed Windows shell resident indefinitely. The
        // bundled daemon is a separate process and therefore keeps serving.
        .build(context)
        .expect("SAGE native shell runtime failed")
        .run(|_app, _event| {
            // Finder can reopen the existing process without launching another
            // executable. Tao declines AppKit's default when no window is visible.
            #[cfg(target_os = "macos")]
            if let tauri::RunEvent::Reopen {
                has_visible_windows: false,
                ..
            } = _event
                && _app
                    .get_window("main")
                    .is_some_and(|window| matches!(window.is_minimized(), Ok(true)))
            {
                focus_main_window(_app);
            }
        });
}

fn build_dashboard(
    #[cfg(not(target_os = "macos"))] app: &tauri::AppHandle,
    session: SharedSession,
    #[cfg(target_os = "macos")] frame: &tauri::Window,
) -> Result<(), Box<dyn std::error::Error>> {
    let nav_session = Arc::clone(&session);
    let load_session = Arc::clone(&session);
    let url = WebviewUrl::App("index.html".into());
    #[cfg(not(target_os = "macos"))]
    let window = window::dashboard(WebviewWindowBuilder::new(app, "main", url)).title("SAGE");
    #[cfg(target_os = "macos")]
    let window = {
        let pending_rule = webview_network::begin_content_rule()?;
        let confinement = webview_network::configuration(pending_rule)?;
        if confinement.proxy_active {
            eprintln!("{}", webview_network::ACTIVE_LOG_MARKER);
        }
        eprintln!("{}", webview_network::CONTENT_RULE_ACTIVE_LOG_MARKER);
        const MACOS_OVERLAY_INIT_SCRIPT: &str = r#"(function(){
            var mark = function(){ if (document.documentElement) document.documentElement.classList.add('sage-native-macos'); };
            mark();
            if (!document.documentElement) document.addEventListener('DOMContentLoaded', mark, { once: true });
        })();"#;
        tauri::WebviewBuilder::new("main", url)
            .with_webview_configuration(confinement.configuration)
            .auto_resize()
            .focused(false)
            .use_https_scheme(true)
            .devtools(cfg!(debug_assertions))
            .initialization_script(MACOS_OVERLAY_INIT_SCRIPT)
    };
    let window = window
        .on_navigation(move |url| navigation_allowed(url, &nav_session))
        .on_page_load(move |_window, page| {
            let mut state = load_session.lock().expect("shell session lock");
            let dashboard = state
                .pin
                .as_ref()
                .is_some_and(|pin| url_matches_pin(page.url(), pin));
            if dashboard {
                state.dashboard = DashboardLoad::Idle;
            }
            #[cfg(target_os = "macos")]
            if matches!(page.event(), tauri::webview::PageLoadEvent::Finished)
                && (dashboard || startup_recovery_loaded(&state, page.url()))
            {
                drop(state);
                startup::finish(&_window);
            }
        })
        .on_new_window({
            let external_session = Arc::clone(&session);
            move |url, _| {
                if external_url_allowed(&url, &external_session) {
                    open_external(url.as_str());
                }
                tauri::webview::NewWindowResponse::Deny
            }
        });
    #[cfg(target_os = "macos")]
    let window = window.on_download({
        let download_session = Arc::clone(&session);
        move |_, event| backup::handle(&download_session, event)
    });

    #[cfg(target_os = "macos")]
    {
        // Compiling the content rule pumps AppKit. The user may have closed
        // the window while WebKit was working. Don't attach to a stale frame.
        let Some(frame) = frame.app_handle().get_window("main") else {
            return Ok(());
        };
        let webview = frame.add_child(
            window,
            tauri::LogicalPosition::new(0., 0.),
            frame.inner_size()?,
        )?;
        startup::attach(&webview)?;
    }
    #[cfg(not(target_os = "macos"))]
    window.build()?;
    Ok(())
}

#[cfg(target_os = "macos")]
fn build_app_menu<R: tauri::Runtime>(
    app: &tauri::AppHandle<R>,
) -> tauri::Result<tauri::menu::Menu<R>> {
    use tauri::menu::{MenuItem, MenuItemKind, PredefinedMenuItem};
    let menu = tauri::menu::Menu::default(app)?;
    if let Some(MenuItemKind::Submenu(app_menu)) = menu.items()?.into_iter().next() {
        let install = MenuItem::with_id(
            app,
            INSTALL_OFFLINE_PACK_MENU_ID,
            "Install Offline Model Pack…",
            true,
            None::<&str>,
        )?;
        app_menu.insert(&install, 2)?;
        app_menu.insert(&PredefinedMenuItem::separator(app)?, 3)?;
        let backup = MenuItem::with_id(
            app,
            SAVE_FULL_BACKUP_MENU_ID,
            "Save Full Backup…",
            true,
            None::<&str>,
        )?;
        app_menu.insert(&backup, 4)?;
        app_menu.insert(&PredefinedMenuItem::separator(app)?, 5)?;
    }
    Ok(menu)
}

#[cfg(target_os = "macos")]
fn handle_menu_event<R: tauri::Runtime>(app: &tauri::AppHandle<R>, event: tauri::menu::MenuEvent) {
    if event.id().0.as_str() == INSTALL_OFFLINE_PACK_MENU_ID {
        handle_install_offline_pack_menu(app);
    } else if event.id().0.as_str() == SAVE_FULL_BACKUP_MENU_ID {
        handle_save_full_backup_menu(app);
    }
}

#[cfg(target_os = "macos")]
fn handle_install_offline_pack_menu<R: tauri::Runtime>(app: &tauri::AppHandle<R>) {
    let app_for_menu = app.clone();
    let _ = app.run_on_main_thread(move || {
        use objc2_app_kit::{NSAlert, NSModalResponseOK, NSOpenPanel};
        use objc2_foundation::{MainThreadMarker, NSString};

        let Some(mtm) = MainThreadMarker::new() else {
            return;
        };
        let panel = NSOpenPanel::openPanel(mtm);
        panel.setCanChooseFiles(false);
        panel.setCanChooseDirectories(true);
        panel.setAllowsMultipleSelection(false);
        panel.setPrompt(Some(&NSString::from_str("Select Pack")));
        panel.setMessage(Some(&NSString::from_str(
            "Choose the extracted SAGE offline model pack folder. SAGE checks the four files now and verifies their contents at restart.",
        )));
        if panel.runModal() != NSModalResponseOK {
            return;
        }
        let Some(path) = panel.URL().and_then(|url| url.to_file_path()) else {
            let alert = NSAlert::new(mtm);
            alert.setMessageText(&NSString::from_str("Offline model pack folder is unavailable"));
            alert.runModal();
            return;
        };
        let result = select_offline_pack(&sage_home(&app_for_menu), &path);
        let alert = NSAlert::new(mtm);
        match result {
            Ok(()) => {
                alert.setMessageText(&NSString::from_str("Offline model pack selected"));
                alert.setInformativeText(&NSString::from_str(
                    "Keep the folder available, then choose Restart in Settings → Maintenance. SAGE will verify the files and install the models during startup. Your current node is unchanged.",
                ));
            }
            Err(error) => {
                alert.setMessageText(&NSString::from_str("Offline model pack wasn’t selected"));
                alert.setInformativeText(&NSString::from_str(&error));
            }
        }
        alert.runModal();
    });
}

#[cfg(target_os = "macos")]
fn handle_save_full_backup_menu<R: tauri::Runtime>(app: &tauri::AppHandle<R>) {
    let app_for_menu = app.clone();
    let _ = app.run_on_main_thread(move || {
        use objc2_app_kit::{NSAlert, NSModalResponseOK, NSSavePanel};
        use objc2_foundation::{MainThreadMarker, NSString};

        let Some(mtm) = MainThreadMarker::new() else {
            return;
        };
        let panel = NSSavePanel::savePanel(mtm);
        panel.setNameFieldStringValue(&NSString::from_str("SAGE-full-backup.tar.gz"));
        panel.setMessage(Some(&NSString::from_str(
            "SAGE will stop the node, save the backup, then restart. Save any edits first. Choose encrypted storage because the archive includes private keys and is not encrypted.",
        )));
        let destination = loop {
            if panel.runModal() != NSModalResponseOK {
                return;
            }
            let Some(path) = panel.URL().and_then(|url| url.to_file_path()) else {
                return;
            };
            if new_full_backup_destination(&path) {
                break path;
            }
            panel.setMessage(Some(&NSString::from_str(
                "Choose a new name for the backup and its .manifest.json file. Existing files won’t be replaced.",
            )));
        };
        let sender = match app_for_menu.state::<ShellMenuState>().sender.lock() {
            Ok(sender) => sender.clone(),
            Err(_) => {
                let alert = NSAlert::new(mtm);
                alert.setMessageText(&NSString::from_str("Full backup wasn’t started"));
                alert.setInformativeText(&NSString::from_str(
                    "The native shell did not accept the backup request.",
                ));
                alert.runModal();
                return;
            }
        };
        if sender.send(ShellMenuRequest::SaveFullBackup(destination)).is_err() {
            let alert = NSAlert::new(mtm);
            alert.setMessageText(&NSString::from_str("Full backup wasn’t started"));
            alert.setInformativeText(&NSString::from_str(
                "The native shell is no longer supervising the node.",
            ));
            alert.runModal();
        }
    });
}

#[cfg(target_os = "macos")]
fn new_full_backup_destination(path: &Path) -> bool {
    let mut manifest = path.as_os_str().to_os_string();
    manifest.push(".manifest.json");
    path.is_absolute()
        && [path, Path::new(&manifest)].iter().all(|file| {
            file.symlink_metadata()
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        })
}

// Presentation only. A missing status during launch is not a disconnect.
// Keep the supervisor's launch and retry decisions independent of this timer.
#[derive(Default)]
enum StartupDisplay {
    #[default]
    Idle,
    Pending(Instant),
    Failed,
}

impl StartupDisplay {
    fn contact(&mut self, state: control::DaemonState, now: Instant) {
        match state {
            control::DaemonState::Starting if matches!(self, Self::Pending(_)) => (),
            control::DaemonState::Starting => *self = Self::Pending(now),
            control::DaemonState::Failed => *self = Self::Failed,
            _ => *self = Self::Idle,
        }
    }

    fn waiting(&self, now: Instant) -> RecoveryView {
        match self {
            Self::Pending(start) if now.duration_since(*start) >= Duration::from_secs(30) => {
                RecoveryView::SlowStart
            }
            Self::Pending(_) => RecoveryView::Starting,
            Self::Failed => RecoveryView::Failed,
            Self::Idle => RecoveryView::Unavailable,
        }
    }
}

fn supervise<R: tauri::Runtime>(
    app: tauri::AppHandle<R>,
    sage_home: PathBuf,
    session: SharedSession,
    mut initialized: Option<mpsc::SyncSender<()>>,
    menu_requests: mpsc::Receiver<ShellMenuRequest>,
    #[cfg(target_os = "macos")] launch_identity: Option<upgrade_handoff::LaunchIdentity>,
) {
    let mut launch_attempt = None;
    let mut startup = StartupDisplay::Idle;
    let mut supervisor = restart::Supervisor::default();
    let mut offline_pack_checked = false;
    #[cfg(target_os = "macos")]
    let mut handoff_attempted = false;
    #[cfg(target_os = "macos")]
    let mut last_checked_handoff: Option<(u64, u64, String)> = None;
    let require_exact_release = app.config().identifier == PRODUCTION_BUNDLE_IDENTIFIER;
    // On Mac, let WebKit prepare the confined local recovery document while
    // the supervisor contacts the daemon. This signal only means the worker
    // started. A dashboard still requires a verified, renderable status.
    #[cfg(target_os = "macos")]
    signal_initialized(&mut initialized);
    loop {
        while let Ok(request) = menu_requests.try_recv() {
            match request {
                ShellMenuRequest::SaveFullBackup(destination) => {
                    handle_full_backup_request(
                        &app,
                        &sage_home,
                        &destination,
                        &mut supervisor,
                        &mut launch_attempt,
                        &mut startup,
                    );
                }
            }
        }
        let response = control::status_for_bundle(&sage_home, require_exact_release);
        let now = Instant::now();
        match &response {
            Ok((status, peer)) => {
                supervisor.contact(&status.instance_generation, status.state, *peer, now)
            }
            Err(error) if error.is_incompatible() => supervisor.incompatible(),
            _ => (),
        }
        match response {
            Ok((status, _)) if status.state.can_render() => {
                startup.contact(status.state, now);
                if status_matches_launch_attempt(&status, &mut launch_attempt) {
                    if let Some(child) = launch_attempt.take().and_then(|attempt| attempt.child) {
                        supervisor.track(status.instance_generation.clone(), child);
                    }
                    attach_ready(&app, &sage_home, &session, &status);
                } else {
                    show_recovery(&app, &session, RecoveryView::Incompatible, None);
                }
            }
            Ok((status, _)) => {
                if status_matches_launch_attempt(&status, &mut launch_attempt) {
                    startup.contact(status.state, now);
                    let view = match status.state {
                        control::DaemonState::Starting => startup.waiting(now),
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
                if let Some(attempt) = launch_attempt.as_mut()
                    && attempt.observe_exit().is_ok()
                    && attempt.child.is_none()
                    && !attempt.attach_existing
                {
                    startup = StartupDisplay::Failed;
                }
                let view = if error.is_incompatible()
                    || launch_attempt
                        .as_ref()
                        .is_some_and(|attempt| attempt.existing_lock_without_control(now))
                {
                    RecoveryView::Incompatible
                } else {
                    match supervisor.unavailable(now) {
                        restart::Action::Launch => {
                            if !offline_pack_checked {
                                offline_pack_checked = true;
                                // Long model-pack verification must not delay window
                                // creation past the control-plane startup timeout.
                                signal_initialized(&mut initialized);
                                provision_offline_pack_if_present(&app, &sage_home);
                            }
                            match launch_bundled_daemon(&app, &sage_home) {
                                Ok(attempt) => {
                                    startup = StartupDisplay::Pending(now);
                                    launch_attempt = Some(attempt);
                                    RecoveryView::Starting
                                }
                                Err(_) => {
                                    startup = StartupDisplay::Failed;
                                    RecoveryView::Failed
                                }
                            }
                        }
                        restart::Action::Waiting => RecoveryView::Retrying,
                        restart::Action::Exhausted => RecoveryView::Exhausted,
                        restart::Action::Offline => startup.waiting(now),
                    }
                };
                if view == RecoveryView::Incompatible {
                    let browser_fallback_allowed =
                        launch_attempt_allows_browser_fallback(&error, &mut launch_attempt);
                    let browser_fallback = if browser_fallback_allowed {
                        error.browser_origin().map(OriginPin::from_url)
                    } else {
                        None
                    };
                    let view = if browser_fallback_allowed
                        && matches!(
                            error,
                            control::StatusError::Incompatible {
                                version_mismatch: true,
                                ..
                            }
                        ) {
                        RecoveryView::VersionMismatch
                    } else {
                        view
                    };
                    #[cfg(target_os = "macos")]
                    if view == RecoveryView::VersionMismatch
                        && !handoff_attempted
                        && let Some(identity) = launch_identity.as_ref()
                        && let control::StatusError::Incompatible {
                            daemon_version: Some(ref daemon_version),
                            instance_generation: Some(ref generation),
                            daemon_state: Some(daemon_state),
                            ..
                        } = error
                        && try_macos_upgrade_handoff(
                            &app,
                            &sage_home,
                            &session,
                            identity,
                            require_exact_release,
                            daemon_version,
                            generation,
                            daemon_state,
                            &mut last_checked_handoff,
                            &mut handoff_attempted,
                        )
                    {
                        return;
                    }
                    show_recovery_with_browser(&app, &session, view, None, browser_fallback);
                } else {
                    show_recovery(&app, &session, view, None);
                }
            }
        }
        signal_initialized(&mut initialized);
        thread::park_timeout(Duration::from_millis(250));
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
        .env("SAGE_HOME", sage_home)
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
        attach_existing_since: None,
    })
}

fn handle_full_backup_request<R: tauri::Runtime>(
    app: &tauri::AppHandle<R>,
    sage_home: &Path,
    destination: &Path,
    supervisor: &mut restart::Supervisor,
    launch_attempt: &mut Option<LaunchAttempt>,
    startup: &mut StartupDisplay,
) {
    // The picker sends work to the supervisor asynchronously. Recheck both
    // names before interrupting a running node for a now-unusable destination.
    #[cfg(target_os = "macos")]
    if !new_full_backup_destination(destination) {
        show_backup_alert(
            app,
            sage_home,
            "Full backup wasn’t started",
            "The backup name or its .manifest.json file is no longer available. Choose another name.",
        );
        return;
    }
    // A picker can outlive the daemon generation observed by the last poll.
    // Require fresh proof of the exact owned, renderable service before TERM.
    #[cfg(target_os = "macos")]
    if !control::status_for_bundle(
        sage_home,
        app.config().identifier == PRODUCTION_BUNDLE_IDENTIFIER,
    )
    .is_ok_and(|(status, peer)| {
        supervisor.backup_source_matches(&status.instance_generation, status.state, peer)
    }) {
        show_backup_alert(
            app,
            sage_home,
            "Full backup wasn’t started",
            "This app can only back up a running node it started. Wait for SAGE to reconnect. If another app started the node, use that app to stop it before reopening SAGE.",
        );
        return;
    }
    let (backup_result, relaunch_result) = match coordinate_full_backup(
        supervisor,
        destination,
        Duration::from_secs(30),
        |path| run_full_backup_command(app, sage_home, path),
        || launch_bundled_daemon(app, sage_home),
    ) {
        Ok(outcome) => outcome,
        Err(error) => {
            show_backup_alert(app, sage_home, "Full backup wasn’t started", &error);
            return;
        }
    };
    *launch_attempt = None;
    match (backup_result, relaunch_result) {
        (Ok(()), Ok(attempt)) => {
            *startup = StartupDisplay::Pending(Instant::now());
            *launch_attempt = Some(attempt);
            show_backup_alert(
                app,
                sage_home,
                "Full backup saved",
                &format!(
                    "Saved to {}.\n\nSAGE is restarting. This archive is unencrypted and contains private keys; keep it on encrypted storage.",
                    destination.display()
                ),
            );
        }
        (Err(backup_error), Ok(attempt)) => {
            *startup = StartupDisplay::Pending(Instant::now());
            *launch_attempt = Some(attempt);
            show_backup_alert(
                app,
                sage_home,
                "Full backup didn’t finish",
                &format!(
                    "{backup_error}\n\nSAGE is restarting. Wait for the dashboard to reconnect before trying again."
                ),
            );
        }
        (Ok(()), Err(relaunch_error)) => {
            *startup = StartupDisplay::Failed;
            show_backup_alert(
                app,
                sage_home,
                "Backup saved, but SAGE didn’t restart",
                &format!(
                    "Saved to {}.\n\nRestart error: {relaunch_error}",
                    destination.display()
                ),
            );
        }
        (Err(backup_error), Err(relaunch_error)) => {
            *startup = StartupDisplay::Failed;
            show_backup_alert(
                app,
                sage_home,
                "Full backup didn’t finish",
                &format!("{backup_error}\n\nSAGE also didn’t restart: {relaunch_error}"),
            );
        }
    }
}

type FullBackupCoordinated<T> = (Result<(), String>, Result<T, String>);

fn coordinate_full_backup<T>(
    supervisor: &mut restart::Supervisor,
    destination: &Path,
    timeout: Duration,
    run_backup: impl FnOnce(&Path) -> Result<(), String>,
    relaunch: impl FnOnce() -> Result<T, String>,
) -> Result<FullBackupCoordinated<T>, String> {
    let clean_stop = supervisor.stop_owned_for_backup(timeout)?;
    let backup = if clean_stop {
        run_backup(destination)
    } else {
        Err("SAGE did not stop cleanly, so no backup was taken.".to_owned())
    };
    let relaunch_result = relaunch();
    Ok((backup, relaunch_result))
}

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

fn run_full_backup_command<R: tauri::Runtime>(
    app: &tauri::AppHandle<R>,
    sage_home: &Path,
    destination: &Path,
) -> Result<(), String> {
    let daemon = bundled_daemon_path(app)?;
    let mut cmd = Command::new(&daemon);
    scrub_sage_env(&mut cmd);
    let output = cmd
        .args(["backup", "--full", "--out"])
        .arg(destination)
        .env("SAGE_HOME", sage_home)
        .output()
        .map_err(|error| format!("run full backup command: {error}"))?;
    let detail = command_output_detail(&output);
    append_launch_log(
        sage_home,
        "SAGE native shell full backup",
        &format!("full backup command status {}: {detail}", output.status),
    );
    if !output.status.success() {
        return Err(format!(
            "backup command failed ({}): {detail}",
            output.status
        ));
    }
    if !destination.is_file() {
        return Err("backup command finished without writing the archive".into());
    }
    Ok(())
}

fn command_output_detail(output: &std::process::Output) -> String {
    let mut detail = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    if !stderr.is_empty() {
        if !detail.is_empty() {
            detail.push('\n');
        }
        detail.push_str(&stderr);
    }
    if detail.len() > 16_384 {
        let mut start = detail.len() - 16_384;
        while !detail.is_char_boundary(start) {
            start += 1;
        }
        detail = detail[start..].to_owned();
    }
    detail
}

fn show_backup_alert<R: tauri::Runtime>(
    app: &tauri::AppHandle<R>,
    sage_home: &Path,
    title: &str,
    message: &str,
) {
    append_launch_log(
        sage_home,
        "SAGE native shell full backup",
        &format!("{title}: {message}"),
    );
    #[cfg(target_os = "macos")]
    {
        use objc2_app_kit::NSAlert;
        use objc2_foundation::{MainThreadMarker, NSString};
        let title = title.to_owned();
        let message = message.to_owned();
        let app = app.clone();
        let _ = app.run_on_main_thread(move || {
            let Some(mtm) = MainThreadMarker::new() else {
                return;
            };
            let alert = NSAlert::new(mtm);
            alert.setMessageText(&NSString::from_str(&title));
            alert.setInformativeText(&NSString::from_str(&message));
            alert.runModal();
        });
    }
    #[cfg(not(target_os = "macos"))]
    let _ = app;
}

fn provision_offline_pack_if_present<R: tauri::Runtime>(
    app: &tauri::AppHandle<R>,
    sage_home: &Path,
) {
    match offline_pack_source_directory(sage_home) {
        Ok(Some(_)) => {}
        Ok(None) => return,
        Err(error) => {
            append_launch_log(
                sage_home,
                "SAGE native shell offline model pack",
                &format!("offline model pack was not provisioned: {error}"),
            );
            return;
        }
    }
    let daemon = match bundled_daemon_path(app) {
        Ok(daemon) => daemon,
        Err(error) => {
            append_launch_log(
                sage_home,
                "SAGE native shell offline model pack",
                &format!("offline model pack was not provisioned: {error}"),
            );
            return;
        }
    };
    match provision_offline_pack_with_daemon(&daemon, sage_home) {
        Ok(true) => append_launch_log(
            sage_home,
            "SAGE native shell offline model pack",
            "offline model pack provisioned",
        ),
        Ok(false) => (),
        Err(error) => append_launch_log(
            sage_home,
            "SAGE native shell offline model pack",
            &format!("offline model pack was not provisioned: {error}"),
        ),
    }
}

fn provision_offline_pack_with_daemon(daemon: &Path, sage_home: &Path) -> Result<bool, String> {
    let Some(pack_dir) = offline_pack_source_directory(sage_home)? else {
        return Ok(false);
    };
    let fingerprint = offline_pack_marker_fingerprint(&pack_dir, daemon)?;
    if fingerprint.is_empty() {
        return Ok(false);
    }
    let marker = sage_home.join("offline-pack.installed");
    if std::fs::read_to_string(&marker).ok().as_deref() == Some(fingerprint.as_str())
        && offline_pack_installed_artifacts_intact(sage_home)
    {
        return Ok(false);
    }
    let mut cmd = Command::new(daemon);
    scrub_sage_env(&mut cmd);
    let output = cmd
        .args(["models", "provision-offline", "--dir"])
        .arg(&pack_dir)
        .env("SAGE_HOME", sage_home)
        .output()
        .map_err(|error| format!("run bundled offline model pack command: {error}"))?;
    let detail = command_output_detail(&output);
    if !output.status.success() {
        return Err(format!(
            "offline model pack command failed ({}): {detail}",
            output.status
        ));
    }
    std::fs::create_dir_all(sage_home)
        .map_err(|error| format!("create SAGE home for pack marker: {error}"))?;
    let nonce = getrandom::u64().unwrap_or(0);
    let temporary = sage_home.join(format!(
        ".offline-pack.installed.{}.{nonce:016x}.tmp",
        std::process::id()
    ));
    let mut temp_options = OpenOptions::new();
    temp_options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        temp_options.mode(0o600);
    }
    let mut temp_file = temp_options
        .open(&temporary)
        .map_err(|error| format!("create offline pack marker: {error}"))?;
    if let Err(error) = temp_file.write_all(fingerprint.as_bytes()) {
        drop(temp_file);
        let _ = std::fs::remove_file(&temporary);
        return Err(format!("write offline pack marker: {error}"));
    }
    drop(temp_file);
    if let Err(error) = std::fs::rename(&temporary, &marker) {
        let _ = std::fs::remove_file(&temporary);
        return Err(format!("install offline pack marker: {error}"));
    }
    Ok(true)
}

const OFFLINE_PACK_EMBEDDING_SHA256: &str =
    "970aa74c0a90ef7482477cf803618e776e173c007bf957f635f1015bfcfef0e6";
const OFFLINE_PACK_EMBEDDING_BYTES: u64 = 274_290_656;
const OFFLINE_PACK_RERANKER_BYTES: u64 = 635_676_416;
// Unpacked binaries, matching DarwinARM64ExecutableBytes in ollamad and rerankd.
const MAC_ARM64_OLLAMA_BYTES: u64 = 66_986_864;
const MAC_ARM64_LLAMA_SERVER_BYTES: u64 = 33_472;

fn regular_file_with_len(path: &Path, want: Option<u64>) -> bool {
    match std::fs::metadata(path) {
        Ok(metadata) => {
            metadata.is_file()
                && metadata.len() > 0
                && want.is_none_or(|expected| metadata.len() == expected)
        }
        Err(_) => false,
    }
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
fn offline_pack_engine_intact(candidates: &[PathBuf], expected: u64) -> bool {
    use std::os::unix::fs::PermissionsExt;

    // Use the first non-directory candidate, just like ollamad.managedBinaryPath.
    candidates
        .iter()
        .filter_map(|path| std::fs::metadata(path).ok())
        .find(|st| !st.is_dir())
        .is_some_and(|st| {
            st.is_file() && st.len() == expected && st.permissions().mode() & 0o100 != 0
        })
}

#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
fn offline_pack_engine_intact(candidates: &[PathBuf], _expected: u64) -> bool {
    candidates
        .iter()
        .any(|path| regular_file_with_len(path, None))
}

// A matching source fingerprint is not enough to skip repair: the managed
// outputs can be deleted or truncated independently of the offline pack. Keep
// these paths/lengths aligned with internal/offlinepack.installedArtifactsIntact.
fn offline_pack_installed_artifacts_intact(sage_home: &Path) -> bool {
    let exe = std::env::consts::EXE_SUFFIX;
    let ollama_candidates = [
        sage_home.join("ollama").join(format!("ollama{exe}")),
        sage_home
            .join("ollama")
            .join("bin")
            .join(format!("ollama{exe}")),
        sage_home
            .join("ollama")
            .join("ollama")
            .join(format!("ollama{exe}")),
    ];
    if !offline_pack_engine_intact(&ollama_candidates, MAC_ARM64_OLLAMA_BYTES) {
        return false;
    }
    let embedding_blob = sage_home
        .join("ollama-models")
        .join("blobs")
        .join(format!("sha256-{OFFLINE_PACK_EMBEDDING_SHA256}"));
    if !regular_file_with_len(&embedding_blob, Some(OFFLINE_PACK_EMBEDDING_BYTES)) {
        return false;
    }
    let embedding_manifest = sage_home
        .join("ollama-models")
        .join("manifests")
        .join("registry.ollama.ai")
        .join("library")
        .join("nomic-embed-text")
        .join("latest");
    if !regular_file_with_len(&embedding_manifest, None) {
        return false;
    }
    if !offline_pack_engine_intact(
        &[sage_home
            .join("llama.cpp")
            .join(format!("llama-server{exe}"))],
        MAC_ARM64_LLAMA_SERVER_BYTES,
    ) {
        return false;
    }
    regular_file_with_len(
        &sage_home
            .join("models")
            .join("bge-reranker-v2-m3-Q8_0.gguf"),
        Some(OFFLINE_PACK_RERANKER_BYTES),
    )
}

fn offline_pack_marker_fingerprint(pack_dir: &Path, daemon: &Path) -> Result<String, String> {
    let pack_dir = std::fs::canonicalize(pack_dir)
        .map_err(|error| format!("resolve offline model pack folder: {error}"))?;
    let daemon = std::fs::canonicalize(daemon)
        .map_err(|error| format!("resolve bundled SAGE daemon for offline pack: {error}"))?;
    let pack_files = offline_pack_fingerprint(&pack_dir)?;
    if pack_files.is_empty() {
        return Ok(String::new());
    }
    let daemon_metadata = std::fs::metadata(&daemon)
        .map_err(|error| format!("inspect bundled SAGE daemon for offline pack: {error}"))?;
    let daemon_modified = daemon_metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| format!("{}.{}", duration.as_secs(), duration.subsec_nanos()))
        .unwrap_or_default();
    Ok(format!(
        "pack\t{}\n{pack_files}daemon\t{}\t{}\t{daemon_modified}\n",
        pack_dir.display(),
        daemon.display(),
        daemon_metadata.len()
    ))
}

// The daemon gives the fixed folder priority over the saved picker path.
// Check the cheap metadata here; the daemon still verifies content at install.
#[cfg(target_os = "macos")]
fn select_offline_pack(sage_home: &Path, source: &Path) -> Result<(), String> {
    let direct = sage_home.join("offline-pack");
    if direct.is_dir() && std::fs::canonicalize(&direct).ok() != std::fs::canonicalize(source).ok()
    {
        return Err(format!(
            "SAGE already uses {}. Choose that folder, or move it aside before choosing another pack.",
            direct.display()
        ));
    }
    let pins: serde_json::Value = serde_json::from_str(include_str!(
        "../../../scripts/macos-offline-pack-pins.json"
    ))
    .map_err(|_| "SAGE couldn’t read its offline pack requirements.")?;
    let invalid = "SAGE couldn’t identify the required offline pack files.";
    let files = pins["architectures"]["arm64"]
        .as_array()
        .filter(|files| files.len() == 4)
        .ok_or(invalid)?;
    for file in files {
        let name = file["name"].as_str().ok_or(invalid)?;
        let size = file["size_bytes"].as_u64().ok_or(invalid)?;
        if !regular_file_with_len(&source.join(name), Some(size)) {
            return Err(format!(
                "{name} is missing or has the wrong size. Choose the extracted Apple Silicon pack folder containing all four files."
            ));
        }
    }
    save_offline_pack_source(sage_home, source)
}

#[cfg_attr(not(any(target_os = "macos", test)), allow(dead_code))]
fn save_offline_pack_source(sage_home: &Path, source: &Path) -> Result<(), String> {
    let canonical = std::fs::canonicalize(source)
        .map_err(|error| format!("resolve selected offline model pack folder: {error}"))?;
    if !canonical.is_dir() {
        return Err("offline model pack selection must be a folder".into());
    }
    let rendered = canonical
        .to_str()
        .ok_or_else(|| "offline model pack path is not valid UTF-8".to_owned())?;
    if rendered.contains('\n') || rendered.contains('\r') {
        return Err("offline model pack path cannot contain a newline".into());
    }
    std::fs::create_dir_all(sage_home)
        .map_err(|error| format!("create SAGE home for offline pack path: {error}"))?;
    let nonce = getrandom::u64().unwrap_or(0);
    let temporary = sage_home.join(format!(
        ".offline-pack.path.{}.{nonce:016x}.tmp",
        std::process::id()
    ));
    let mut temp_options = OpenOptions::new();
    temp_options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        temp_options.mode(0o600);
    }
    let write_result = temp_options
        .open(&temporary)
        .and_then(|mut file| file.write_all(rendered.as_bytes()));
    if let Err(error) = write_result {
        let _ = std::fs::remove_file(&temporary);
        return Err(format!("write offline model pack path: {error}"));
    }
    if let Err(error) = std::fs::rename(&temporary, sage_home.join("offline-pack.path")) {
        let _ = std::fs::remove_file(&temporary);
        return Err(format!("save offline model pack path: {error}"));
    }
    Ok(())
}

fn offline_pack_source_directory(sage_home: &Path) -> Result<Option<PathBuf>, String> {
    let direct = sage_home.join("offline-pack");
    if direct.is_dir() {
        return std::fs::canonicalize(&direct)
            .map(Some)
            .map_err(|error| format!("resolve offline model pack folder: {error}"));
    }
    let pointer = sage_home.join("offline-pack.path");
    let raw = match std::fs::read_to_string(&pointer) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("read offline model pack path: {error}")),
    };
    let selected = PathBuf::from(raw.trim_end_matches(['\r', '\n']));
    if selected.as_os_str().is_empty() {
        return Err("offline model pack path is empty".into());
    }
    if !selected.is_absolute() || !selected.is_dir() {
        return Err(format!(
            "configured offline model pack folder is unavailable: {}",
            selected.display()
        ));
    }
    std::fs::canonicalize(&selected)
        .map(Some)
        .map_err(|error| format!("resolve configured offline model pack folder: {error}"))
}

fn offline_pack_fingerprint(pack_dir: &Path) -> Result<String, String> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(pack_dir).map_err(|error| {
        format!(
            "read offline model pack directory {}: {error}",
            pack_dir.display()
        )
    })? {
        let entry = entry.map_err(|error| format!("read offline model pack entry: {error}"))?;
        let name = entry.file_name();
        if name.to_string_lossy().starts_with('.') {
            continue;
        }
        let metadata = std::fs::metadata(entry.path())
            .map_err(|error| format!("inspect offline model pack entry: {error}"))?;
        if !metadata.is_file() {
            continue;
        }
        let modified = metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|duration| format!("{}.{}", duration.as_secs(), duration.subsec_nanos()))
            .unwrap_or_default();
        files.push(format!(
            "{}\t{}\t{}",
            name.to_string_lossy(),
            metadata.len(),
            modified
        ));
    }
    files.sort();
    if files.is_empty() {
        return Ok(String::new());
    }
    Ok(files.join("\n") + "\n")
}

fn append_launch_log(sage_home: &Path, section: &str, message: &str) {
    if let Ok(mut log) = open_launch_log(sage_home) {
        let _ = writeln!(log, "\n--- {section} ---\n{message}");
    }
}

#[cfg(unix)]
fn current_unix_euid() -> u32 {
    unsafe extern "C" {
        fn geteuid() -> u32;
    }
    // SAFETY: POSIX geteuid has no preconditions and cannot fail.
    unsafe { geteuid() }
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
        options.custom_flags(libc::O_NOFOLLOW);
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
    let metadata = std::fs::symlink_metadata(&path)
        .map_err(|error| format!("bundled SAGE daemon is unavailable: {error}"))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err("bundled SAGE daemon path must be a regular non-symlink file".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = metadata.permissions().mode();
        if mode & 0o111 == 0 {
            return Err("bundled SAGE daemon is not executable".into());
        }
        if mode & 0o022 != 0 {
            return Err("bundled SAGE daemon must not be group- or world-writable".into());
        }
    }
    Ok(path)
}

#[cfg(target_os = "macos")]
#[allow(clippy::too_many_arguments)]
fn try_macos_upgrade_handoff<R: tauri::Runtime>(
    app: &tauri::AppHandle<R>,
    sage_home: &Path,
    session: &SharedSession,
    identity: &upgrade_handoff::LaunchIdentity,
    require_exact_release: bool,
    daemon_version: &str,
    instance_generation: &str,
    daemon_state: control::DaemonState,
    last_checked: &mut Option<(u64, u64, String)>,
    handoff_attempted: &mut bool,
) -> bool {
    let check = upgrade_handoff::check_and_record_handoff(
        sage_home,
        identity,
        env!("CARGO_PKG_VERSION"),
        &app.config().identifier,
        require_exact_release,
        daemon_version,
        instance_generation,
        daemon_state,
        last_checked,
    );
    let upgrade_handoff::HandoffCheck::Ready {
        bundle_root,
        normalized_version,
    } = check
    else {
        return false;
    };

    *handoff_attempted = true;
    // Drop the single-instance flock and unlink the old socket BEFORE launching
    // the upgraded bundle so the new shell becomes primary immediately and old
    // process teardown cannot delete the new instance's socket.
    if let Some(state) = app.try_state::<InstanceGuardState>()
        && let Ok(mut slot) = state.guard.lock()
    {
        drop(slot.take());
    }

    // Forward the resolved absolute SAGE_HOME whenever SAGE_HOME was explicitly
    // set so LaunchServices (which spawns with CWD `/`) never misresolves a
    // relative SAGE_HOME path.
    let explicit_home = std::env::var_os("SAGE_HOME")
        .filter(|value| !value.is_empty())
        .map(|_| {
            std::fs::canonicalize(sage_home)
                .unwrap_or_else(|_| {
                    if sage_home.is_absolute() {
                        sage_home.to_path_buf()
                    } else {
                        std::env::current_dir()
                            .map(|cwd| cwd.join(sage_home))
                            .unwrap_or_else(|_| sage_home.to_path_buf())
                    }
                })
                .into_os_string()
        });
    let mut cmd = upgrade_handoff::build_open_command(&bundle_root, explicit_home.as_deref());
    match cmd.status() {
        Ok(status) if status.success() => {
            let msg = format!(
                "handing off to upgraded bundle {} ({normalized_version})",
                bundle_root.display()
            );
            eprintln!("SAGE shell: {msg}");
            append_launch_log(sage_home, "SAGE native shell upgrade handoff", &msg);
            app.exit(0);
            true
        }
        other => {
            let msg = format!(
                "failed to launch upgraded bundle {} ({normalized_version}): {other:?}",
                bundle_root.display()
            );
            eprintln!("SAGE shell: {msg}");
            append_launch_log(sage_home, "SAGE native shell upgrade handoff", &msg);
            // Best-effort restore the single-instance listener if relaunch failed.
            let reopen_session = Arc::clone(session);
            let reopen_handle = app.clone();
            if let Ok(Some(guard)) = reopen::acquire_and_listen(sage_home, move |route| {
                if let Some(route) = route.filter(|r| valid_route(r)) {
                    enqueue_route(&reopen_session, route);
                }
                focus_main_window(&reopen_handle);
            }) && let Some(state) = app.try_state::<InstanceGuardState>()
                && let Ok(mut slot) = state.guard.lock()
            {
                *slot = Some(guard);
            }
            false
        }
    }
}

fn attach_ready<R: tauri::Runtime>(
    app: &tauri::AppHandle<R>,
    #[cfg_attr(not(target_os = "macos"), allow(unused_variables))] sage_home: &Path,
    session: &SharedSession,
    status: &control::Status,
) {
    let Some(window) = app.get_webview_window("main") else {
        #[cfg(target_os = "macos")]
        startup::request(app, false);
        return;
    };
    let Ok(origin) = control::validate_origin(&status.ui_origin) else {
        show_recovery(app, session, RecoveryView::Incompatible, None);
        return;
    };
    let pin = OriginPin::from_url(&origin);
    let now = Instant::now();
    let (changed, inspect_dashboard) = {
        let state = session.lock().expect("shell session lock");
        let changed = !state.attached
            || state.generation.as_deref() != Some(status.instance_generation.as_str())
            || state.pin.as_ref() != Some(&pin);
        // There is no URL to remember before the first pin. A synchronous
        // getter here would block on a brand new WebView for no reason.
        let inspect_dashboard =
            (changed && state.pin.is_some()) || dashboard_needs_current_url(&state.dashboard, now);
        (changed, inspect_dashboard)
    };
    let current_url = if inspect_dashboard {
        window.url().ok()
    } else {
        None
    };
    let destination = {
        let mut state = session.lock().expect("shell session lock");
        if changed {
            remember_current_route(&mut state, current_url.as_ref());
        }
        state.pin = Some(pin.clone());
        state.generation = Some(status.instance_generation.clone());
        state.attached = true;
        state.recovery_view = None;
        state.browser_fallback = None;
        dashboard_destination(&mut state, &pin, changed, current_url.as_ref(), now)
    };
    #[cfg(target_os = "macos")]
    if changed {
        upgrade_handoff::clear_handoff_stamp(sage_home);
    }

    if let Some(url) = destination
        && window.navigate(url).is_err()
    {
        show_recovery(app, session, RecoveryView::Unavailable, None);
    }
}

fn dashboard_needs_current_url(dashboard: &DashboardLoad, now: Instant) -> bool {
    match dashboard {
        DashboardLoad::Idle => false,
        DashboardLoad::Opening(start) => {
            now.saturating_duration_since(*start) >= Duration::from_secs(10)
        }
        DashboardLoad::AwaitingRetry => true,
    }
}

// navigate() accepts the request before WebKit commits the page. If the
// local recovery document is still showing, offer help without reloading a
// working dashboard or sending the user back through service startup.
fn dashboard_destination(
    state: &mut ShellSession,
    pin: &OriginPin,
    changed: bool,
    current: Option<&Url>,
    now: Instant,
) -> Option<Url> {
    let local = current.filter(|url| bundled_asset_url(url));
    let retry = matches!(state.dashboard, DashboardLoad::AwaitingRetry)
        && local.and_then(Url::fragment) == Some("retry-dashboard");
    if changed || retry || !state.pending_routes.is_empty() {
        if let Some(route) = state.pending_routes.pop_front() {
            state.last_route = Some(route);
        }
        // A warm deep link only changes the fragment of an already loaded
        // dashboard. WebKit won't emit a new page commit to disarm a timer.
        if changed || !matches!(state.dashboard, DashboardLoad::Idle) {
            state.dashboard = DashboardLoad::Opening(now);
        }
        return Some(pinned_ui_url(pin, state.last_route.as_deref()));
    }
    if let DashboardLoad::Opening(start) = state.dashboard
        && now.duration_since(start) >= Duration::from_secs(10)
    {
        state.dashboard = DashboardLoad::AwaitingRetry;
        return Some(recovery_url(RecoveryView::DashboardDelayed, None));
    }
    None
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
        #[cfg(target_os = "macos")]
        startup::request(app, view == RecoveryView::Starting);
        return;
    };
    // Recovery-to-recovery updates have no dashboard route to preserve and
    // must not wait on a synchronous WebView getter. Only query the URL while
    // a dashboard is still attached and its current route can be remembered.
    let current_url = recovery_needs_current_url(session)
        .then(|| window.url().ok())
        .flatten();
    let should_navigate = {
        let mut state = session.lock().expect("shell session lock");
        remember_current_route(&mut state, current_url.as_ref());
        let changed = state.recovery_view != Some(view)
            || state.attached
            || state.browser_fallback != browser_fallback;
        state.pin = None;
        state.attached = false;
        state.dashboard = DashboardLoad::Idle;
        if let Some(generation) = generation {
            state.generation = Some(generation);
        }
        state.recovery_view = Some(view);
        state.browser_fallback = browser_fallback.clone();
        changed
    };
    if should_navigate {
        let result = window.navigate(recovery_url(view, browser_fallback.as_ref()));
        if view == RecoveryView::VersionMismatch && result.is_ok() {
            eprintln!("SAGE shell: requested version mismatch recovery");
        }
    }
}

#[cfg(target_os = "macos")]
fn startup_recovery_loaded(state: &ShellSession, url: &Url) -> bool {
    let view = match state.dashboard {
        DashboardLoad::AwaitingRetry => RecoveryView::DashboardDelayed,
        _ => match state.recovery_view {
            Some(view) => view,
            None => return false,
        },
    };
    url == &recovery_url(view, state.browser_fallback.as_ref())
}

fn recovery_needs_current_url(session: &SharedSession) -> bool {
    session.lock().expect("shell session lock").attached
}

fn remember_current_route(state: &mut ShellSession, current: Option<&Url>) {
    let (Some(pin), Some(url)) = (state.pin.as_ref(), current) else {
        return;
    };
    if url_matches_pin(url, pin) && url.path() == "/ui/" {
        // A link can open a one-time dialog or name a private access target.
        // Reopen its page, not that request or an unrelated previous route.
        state.last_route = url.fragment().and_then(|fragment| {
            if valid_route(fragment) {
                return Some(fragment.to_owned());
            }
            let (page, _) = fragment.split_once('?')?;
            matches!(page, "/access" | "/network" | "/search").then(|| page.to_owned())
        });
    }
}

fn enqueue_route(session: &SharedSession, route: String) {
    let mut state = session.lock().expect("shell session lock");
    if state.pending_routes.len() == MAX_PENDING_ROUTES {
        state.pending_routes.pop_front();
    }
    state.pending_routes.push_back(route);
}

fn enqueue_open_urls<I>(session: &SharedSession, urls: I)
where
    I: IntoIterator<Item = Url>,
{
    for url in urls {
        if let Some(route) = parse_deep_link(url.as_str()) {
            enqueue_route(session, route);
        }
    }
}

fn focus_main_window<R: tauri::Runtime, M: Manager<R>>(manager: &M) {
    #[cfg(target_os = "macos")]
    reopen::focus_existing(manager.app_handle());
    #[cfg(not(target_os = "macos"))]
    if let Some(window) = manager.get_webview_window("main") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
    }
}

fn sage_home<R: tauri::Runtime>(app: &tauri::AppHandle<R>) -> PathBuf {
    resolve_sage_home(std::env::var_os("SAGE_HOME").map(PathBuf::from), || {
        app.path().home_dir().expect("home directory unavailable")
    })
}

// Match SageHome in cmd/sage-gui/config.go so status, logs, backups and the
// launched daemon all use the same profile, including an empty override.
fn resolve_sage_home(configured: Option<PathBuf>, user_home: impl FnOnce() -> PathBuf) -> PathBuf {
    let Some(path) = configured.filter(|path| !path.as_os_str().is_empty()) else {
        return user_home().join(".sage");
    };
    if let Ok(relative) = path.strip_prefix("~") {
        return user_home().join(relative);
    }
    path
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
    let no_credentials =
        url.username().is_empty() && url.password().is_none() && url.port().is_none();
    #[cfg(windows)]
    {
        no_credentials && url.scheme() == "https" && url.host_str() == Some("tauri.localhost")
    }
    #[cfg(not(windows))]
    {
        no_credentials && url.scheme() == "tauri" && url.host_str() == Some("localhost")
    }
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
    let mut url = Url::parse(&format!("{}://{}:{}/ui/", pin.scheme, pin.host, pin.port))
        .expect("validated pin builds a URL");
    if let Some(route) = route {
        url.set_fragment(Some(route));
    }
    url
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
        || url.port().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return None;
    }
    let host = url.host_str()?;
    if !matches!(
        host,
        "brain" | "search" | "pipeline" | "tasks" | "settings" | "explore"
    ) {
        return None;
    }
    let path = url.path().trim_matches('/');
    let route = match (host, path) {
        // The dashboard routes a single-agent search through the query string,
        // while the native URL keeps a bounded path segment for readability.
        ("search", "") => "/search".to_owned(),
        ("search", agent) => format!("/search?agent={agent}"),
        (_, "") => format!("/{host}"),
        _ => return None,
    };
    valid_route(&route).then_some(route)
}

fn valid_route(route: &str) -> bool {
    !route.is_empty()
        && route.len() <= MAX_ROUTE_BYTES
        && match route.strip_prefix("/search?agent=") {
            Some(agent) => valid_search_agent(agent),
            None => route
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || "-_/".contains(character)),
        }
}

fn valid_search_agent(agent: &str) -> bool {
    if agent.is_empty() {
        return false;
    }
    let bytes = agent.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                index += 1;
            }
            b'%' if index + 2 < bytes.len()
                && bytes[index + 1].is_ascii_hexdigit()
                && bytes[index + 2].is_ascii_hexdigit() =>
            {
                let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).ok();
                let Some(decoded) = hex.and_then(|pair| u8::from_str_radix(pair, 16).ok()) else {
                    return false;
                };
                if decoded < 0x20 || decoded == 0x7f {
                    return false;
                }
                index += 3;
            }
            _ => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shell_and_daemon_use_the_same_profile_for_empty_and_tilde_overrides() {
        let home = || PathBuf::from("/Users/test");
        for configured in [None, Some(PathBuf::new())] {
            assert_eq!(resolve_sage_home(configured, home), home().join(".sage"));
        }
        assert_eq!(resolve_sage_home(Some("~".into()), home), home());
        assert_eq!(
            resolve_sage_home(Some("~/SAGE Test".into()), home),
            home().join("SAGE Test"),
        );
        for path in ["/profiles/spare", "local-profile", "~someone/other"] {
            assert_eq!(resolve_sage_home(Some(path.into()), home), Path::new(path));
        }
    }

    #[test]
    fn warm_deep_link_does_not_interrupt_the_dashboard_after_ten_seconds() {
        let now = Instant::now();
        let pin = OriginPin::from_url(&Url::parse("http://127.0.0.1:41234").unwrap());
        let mut state = ShellSession {
            attached: true,
            pin: Some(pin.clone()),
            ..ShellSession::default()
        };
        state.pending_routes.push_back("/tasks".into());
        let tasks = pinned_ui_url(&pin, Some("/tasks"));
        assert_eq!(
            dashboard_destination(&mut state, &pin, false, None, now),
            Some(tasks.clone()),
        );
        // WKWebView doesn't report a new page commit for a fragment-only link.
        let later = now + Duration::from_secs(11);
        assert!(!dashboard_needs_current_url(&state.dashboard, later));
        assert!(dashboard_destination(&mut state, &pin, false, Some(&tasks), later).is_none());
    }

    #[test]
    fn reconnect_preserves_the_current_page_without_replaying_private_parameters() {
        let pin = OriginPin::from_url(&Url::parse("http://127.0.0.1:41234").unwrap());
        for (fragment, expected) in [
            (Some("/network?connect=1"), Some("/network")),
            (Some("/access?agent=operator&inbox=1"), Some("/access")),
            (
                Some("/search?agent=agent-123"),
                Some("/search?agent=agent-123"),
            ),
            (Some("/search?agent=agent-123&other=value"), Some("/search")),
            (None, None),
        ] {
            let mut state = ShellSession {
                pin: Some(pin.clone()),
                last_route: Some("/settings".into()),
                ..ShellSession::default()
            };
            let current = pinned_ui_url(&pin, fragment);
            remember_current_route(&mut state, Some(&current));
            assert_eq!(
                dashboard_destination(&mut state, &pin, true, Some(&current), Instant::now()),
                Some(pinned_ui_url(&pin, expected)),
                "recovering {fragment:?}",
            );
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn mac_help_waits_for_the_requested_recovery_document() {
        let mut state = ShellSession::default();
        let bare = recovery_base_url();
        let starting = recovery_url(RecoveryView::Starting, None);
        assert!(!startup_recovery_loaded(&state, &bare));
        assert!(!startup_recovery_loaded(&state, &starting));
        state.recovery_view = Some(RecoveryView::Starting);
        assert!(startup_recovery_loaded(&state, &starting));
        for view in [RecoveryView::Locked, RecoveryView::Failed] {
            state.recovery_view = Some(view);
            assert!(!startup_recovery_loaded(&state, &bare));
            assert!(!startup_recovery_loaded(&state, &starting));
            assert!(startup_recovery_loaded(&state, &recovery_url(view, None)));
        }
        let pin = OriginPin::from_url(&Url::parse("http://127.0.0.1:41234").unwrap());
        let mismatch = RecoveryView::VersionMismatch;
        state.recovery_view = Some(mismatch);
        state.browser_fallback = Some(pin.clone());
        assert!(!startup_recovery_loaded(
            &state,
            &recovery_url(mismatch, None)
        ));
        assert!(startup_recovery_loaded(
            &state,
            &recovery_url(mismatch, Some(&pin))
        ));
        let delayed = recovery_url(RecoveryView::DashboardDelayed, None);
        state = ShellSession::default();
        state.dashboard = DashboardLoad::Opening(Instant::now());
        assert!(!startup_recovery_loaded(&state, &delayed));
        state.dashboard = DashboardLoad::AwaitingRetry;
        assert!(startup_recovery_loaded(&state, &delayed));
    }

    #[test]
    fn dashboard_retry_waits_for_user_and_keeps_the_requested_route() {
        let now = Instant::now();
        let later = now + Duration::from_secs(10);
        let pin = OriginPin::from_url(&Url::parse("http://127.0.0.1:41234").unwrap());
        let mut state = ShellSession::default();
        state.pending_routes.push_back("/settings".into());
        let connecting = recovery_url(RecoveryView::Starting, None);
        let destination = pinned_ui_url(&pin, Some("/settings"));
        assert_eq!(
            dashboard_destination(&mut state, &pin, true, Some(&connecting), now),
            Some(destination.clone())
        );
        assert!(dashboard_destination(&mut state, &pin, false, Some(&connecting), now).is_none());
        assert!(dashboard_destination(&mut state, &pin, false, Some(&destination), now).is_none());
        let help = recovery_url(RecoveryView::DashboardDelayed, None);
        assert_eq!(
            dashboard_destination(&mut state, &pin, false, Some(&destination), later),
            Some(help.clone())
        );
        assert!(dashboard_destination(&mut state, &pin, false, Some(&help), later).is_none());
        let mut retry = help;
        retry.set_fragment(Some("retry-dashboard"));
        assert_eq!(
            dashboard_destination(&mut state, &pin, false, Some(&retry), later),
            Some(destination.clone())
        );
        assert!(dashboard_destination(&mut state, &pin, false, Some(&retry), later).is_none());
        state.dashboard = DashboardLoad::Idle;
        assert!(
            dashboard_destination(&mut state, &pin, false, Some(&destination), later).is_none()
        );
    }

    #[test]
    fn steady_state_attachment_does_not_query_the_webview_url() {
        let now = Instant::now();
        assert!(!dashboard_needs_current_url(&DashboardLoad::Idle, now));
        assert!(!dashboard_needs_current_url(
            &DashboardLoad::Opening(now),
            now + Duration::from_millis(250)
        ));
        assert!(dashboard_needs_current_url(
            &DashboardLoad::Opening(now),
            now + Duration::from_secs(10)
        ));
        assert!(dashboard_needs_current_url(
            &DashboardLoad::AwaitingRetry,
            now
        ));
    }

    #[test]
    fn startup_messages_survive_missed_polls_until_service_recovers() {
        use control::DaemonState;
        let now = Instant::now();
        let later = now + Duration::from_secs(30);
        let mut display = StartupDisplay::Pending(now);
        assert_eq!(
            display.waiting(now + Duration::from_millis(250)),
            RecoveryView::Starting
        );
        display.contact(DaemonState::Starting, later);
        assert_eq!(display.waiting(later), RecoveryView::SlowStart);
        display.contact(DaemonState::Failed, later);
        assert_eq!(
            display.waiting(later + Duration::from_secs(60)),
            RecoveryView::Failed
        );
        display.contact(DaemonState::Starting, later);
        assert_eq!(display.waiting(later), RecoveryView::Starting);
        display.contact(DaemonState::Ready, later);
        assert_eq!(display.waiting(later), RecoveryView::Unavailable);
    }

    #[test]
    fn deep_links_are_bounded_routes() {
        assert_eq!(
            parse_deep_link("sage://search/agent-123"),
            Some("/search?agent=agent-123".into())
        );
        assert_eq!(
            parse_deep_link("sage://search/codex/sage"),
            Some("/search?agent=codex/sage".into())
        );
        assert_eq!(
            parse_deep_link("sage://search/agent%2F123"),
            Some("/search?agent=agent%2F123".into())
        );
        assert_eq!(parse_deep_link("sage://search"), Some("/search".into()));
        assert_eq!(parse_deep_link("sage://tasks"), Some("/tasks".into()));
        assert_eq!(parse_deep_link("sage://explore"), Some("/explore".into()));
        let pin = OriginPin {
            scheme: "http".into(),
            host: "127.0.0.1".into(),
            port: 8080,
        };
        assert_eq!(
            pinned_ui_url(&pin, parse_deep_link("sage://explore").as_deref()).as_str(),
            "http://127.0.0.1:8080/ui/#/explore"
        );
        assert_eq!(
            pinned_ui_url(&pin, parse_deep_link("sage://search/agent-123").as_deref()).as_str(),
            "http://127.0.0.1:8080/ui/#/search?agent=agent-123"
        );
        assert_eq!(parse_deep_link("sage://admin/root"), None);
        assert_eq!(parse_deep_link("sage://tasks:8080"), None);
        assert_eq!(parse_deep_link("sage://search/a%00b"), None);
        assert_eq!(parse_deep_link("sage://search/a%0Ab"), None);
        assert_eq!(parse_deep_link("sage://search/a%7Fb"), None);
        assert_eq!(parse_deep_link("sage://search/a?token=secret"), None);
        assert_eq!(parse_deep_link("sage://tasks/extra"), None);
        assert_eq!(parse_deep_link("sage://search/a&b"), None);
        assert_eq!(parse_deep_link("sage://search/a%2"), None);
        assert_eq!(parse_deep_link("sage://search/a%GG"), None);
        assert_eq!(parse_deep_link("javascript:alert(1)"), None);
        assert_eq!(
            parse_deep_link(&format!("sage://search/{}", "a".repeat(MAX_ROUTE_BYTES))),
            None
        );
    }

    #[test]
    fn initial_launch_urls_are_consumed_before_the_live_listener() {
        let session = Arc::new(Mutex::new(ShellSession::default()));
        enqueue_open_urls(
            &session,
            [
                Url::parse("sage://tasks").unwrap(),
                Url::parse("sage://admin/root").unwrap(),
                Url::parse("sage://search/agent-123").unwrap(),
            ],
        );
        let state = session.lock().unwrap();
        assert_eq!(
            state
                .pending_routes
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["/tasks", "/search?agent=agent-123"]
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
            &Url::parse(&format!("{}#starting", recovery_base_url())).unwrap(),
            &session
        ));
        #[cfg(not(windows))]
        assert!(!navigation_allowed(
            &Url::parse("https://tauri.localhost/index.html#starting").unwrap(),
            &session
        ));
        #[cfg(windows)]
        assert!(!navigation_allowed(
            &Url::parse("tauri://localhost/index.html#starting").unwrap(),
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
        navigation_allowed(
            &Url::parse("http://127.0.0.1:8080/ui/#/search?agent=agent-123").unwrap(),
            &session,
        );
        assert_eq!(
            session.lock().unwrap().last_route.as_deref(),
            Some("/search?agent=agent-123")
        );
        // Recovery browser_fallback must NEVER open inside the shell WebView
        // via same-frame navigation while pin is None; it opens externally only.
        let recovery_session = Arc::new(Mutex::new(ShellSession {
            pin: None,
            browser_fallback: Some(OriginPin {
                scheme: "http".into(),
                host: "127.0.0.1".into(),
                port: 8080,
            }),
            ..ShellSession::default()
        }));
        assert!(!navigation_allowed(
            &Url::parse("http://127.0.0.1:8080/ui/").unwrap(),
            &recovery_session
        ));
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
    fn ipv6_loopback_origin_can_open_a_pinned_dashboard_and_browser_fallback() {
        let origin = control::validate_origin("http://[::1]:41234").unwrap();
        let pin = OriginPin::from_url(&origin);
        let dashboard = pinned_ui_url(&pin, Some("/tasks"));
        assert_eq!(dashboard.as_str(), "http://[::1]:41234/ui/#/tasks");
        assert!(url_matches_pin(&dashboard, &pin));
        let fallback = recovery_url(RecoveryView::VersionMismatch, Some(&pin));
        assert_eq!(
            fallback.query_pairs().next().unwrap().1,
            "http://[::1]:41234/ui/"
        );
        assert!(control::validate_origin("http://[::2]:41234").is_err());
        assert!(control::validate_origin("http://[::1]:41234/ui/").is_err());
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
        }
        std::fs::remove_dir_all(home).expect("remove launch log fixture");
    }

    #[test]
    fn offline_pack_fingerprint_tracks_local_file_changes() {
        let home = std::env::temp_dir().join(format!(
            "sage-shell-offline-pack-fingerprint-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&home);
        let pack = home.join("offline-pack");
        std::fs::create_dir_all(&pack).expect("create pack fixture");
        std::fs::write(pack.join("model.gguf"), b"first").expect("write first pack file");
        let first = offline_pack_fingerprint(&pack).expect("fingerprint first pack");
        assert!(first.contains("model.gguf\t5\t"));

        std::fs::write(pack.join("model.gguf"), b"second version").expect("replace pack file");
        let second = offline_pack_fingerprint(&pack).expect("fingerprint changed pack");
        assert_ne!(first, second);
        assert!(second.contains("model.gguf\t14\t"));
        std::fs::remove_dir_all(home).expect("remove pack fixture");
    }

    #[test]
    fn offline_pack_marker_fingerprint_matches_go_daemon_format() {
        use std::fs::{FileTimes, OpenOptions};
        use std::time::{Duration, UNIX_EPOCH};

        let root = std::env::temp_dir().join(format!(
            "sage-shell-offline-pack-format-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let pack = root.join("pack");
        std::fs::create_dir_all(&pack).expect("create format pack");
        let model = pack.join("a.bin");
        std::fs::write(&model, b"abc").expect("write format model");
        OpenOptions::new()
            .write(true)
            .open(&model)
            .expect("open format model")
            .set_times(
                FileTimes::new()
                    .set_modified(UNIX_EPOCH + Duration::new(1_700_000_000, 123_000_000)),
            )
            .expect("set model mtime");
        let daemon = root.join("sage-gui");
        std::fs::write(&daemon, b"daemon").expect("write format daemon");
        OpenOptions::new()
            .write(true)
            .open(&daemon)
            .expect("open format daemon")
            .set_times(
                FileTimes::new()
                    .set_modified(UNIX_EPOCH + Duration::new(1_700_000_001, 456_000_000)),
            )
            .expect("set daemon mtime");
        let canonical_pack = std::fs::canonicalize(&pack).expect("canonical format pack");
        let canonical_daemon = std::fs::canonicalize(&daemon).expect("canonical format daemon");
        let expected = format!(
            "pack\t{}\na.bin\t3\t1700000000.123000000\ndaemon\t{}\t6\t1700000001.456000000\n",
            canonical_pack.display(),
            canonical_daemon.display()
        );
        assert_eq!(
            offline_pack_marker_fingerprint(&pack, &daemon).expect("marker fingerprint"),
            expected
        );
        std::fs::remove_dir_all(root).expect("remove format fixture");
    }

    fn write_installed_offline_pack_artifacts(home: &Path) {
        for path in [
            home.join("ollama").join("ollama"),
            home.join("ollama-models")
                .join("blobs")
                .join("sha256-970aa74c0a90ef7482477cf803618e776e173c007bf957f635f1015bfcfef0e6"),
            home.join("ollama-models")
                .join("manifests")
                .join("registry.ollama.ai")
                .join("library")
                .join("nomic-embed-text")
                .join("latest"),
            home.join("llama.cpp").join("llama-server"),
        ] {
            std::fs::create_dir_all(path.parent().expect("artifact parent"))
                .expect("create artifact parent");
            std::fs::write(path, b"installed").expect("write installed artifact");
        }
        #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
        for (name, size) in [
            ("ollama/ollama", MAC_ARM64_OLLAMA_BYTES),
            ("llama.cpp/llama-server", MAC_ARM64_LLAMA_SERVER_BYTES),
        ] {
            use std::os::unix::fs::PermissionsExt;

            let file = std::fs::File::create(home.join(name)).expect("create runtime");
            file.set_len(size).expect("size runtime");
            file.set_permissions(std::fs::Permissions::from_mode(0o755))
                .expect("make runtime executable");
        }
        let embedding_blob = home
            .join("ollama-models")
            .join("blobs")
            .join("sha256-970aa74c0a90ef7482477cf803618e776e173c007bf957f635f1015bfcfef0e6");
        std::fs::OpenOptions::new()
            .write(true)
            .open(&embedding_blob)
            .expect("open embedding blob")
            .set_len(274_290_656)
            .expect("size embedding blob");
        let reranker_model = home.join("models").join("bge-reranker-v2-m3-Q8_0.gguf");
        std::fs::create_dir_all(reranker_model.parent().expect("model parent"))
            .expect("create model parent");
        std::fs::File::create(&reranker_model)
            .expect("create reranker model")
            .set_len(635_676_416)
            .expect("size reranker model");
    }

    #[test]
    fn offline_pack_installed_artifact_check_requires_every_pinned_output() {
        let home =
            std::env::temp_dir().join(format!("sage-shell-offline-intact-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        write_installed_offline_pack_artifacts(&home);
        assert!(offline_pack_installed_artifacts_intact(&home));

        let reranker_model = home.join("models").join("bge-reranker-v2-m3-Q8_0.gguf");
        std::fs::OpenOptions::new()
            .write(true)
            .open(&reranker_model)
            .expect("open reranker model")
            .set_len(1)
            .expect("truncate reranker model");
        assert!(!offline_pack_installed_artifacts_intact(&home));

        write_installed_offline_pack_artifacts(&home);
        std::fs::remove_file(
            home.join("ollama-models")
                .join("manifests")
                .join("registry.ollama.ai")
                .join("library")
                .join("nomic-embed-text")
                .join("latest"),
        )
        .expect("remove embedding manifest");
        assert!(!offline_pack_installed_artifacts_intact(&home));
        std::fs::remove_dir_all(home).expect("remove installed artifact fixture");
    }

    // The same Python interpreter as the Mac smoke tests, with no user
    // startup hooks. Install TERM handling before the handshake; shell traps
    // can be deferred while a blocking builtin waits for stdin.
    #[cfg(target_os = "macos")]
    fn backup_child(on_term: &str) -> Child {
        use std::io::Read;
        let mut child = Command::new("python3")
            .args([
                "-I",
                "-B",
                "-S",
                "-c",
                r#"import os, signal, sys
mode = sys.argv[1]
def stop(*_):
    os._exit(int(mode))
signal.signal(signal.SIGTERM, signal.SIG_IGN if mode == "drain" else stop)
os.write(1, b"ready\n")
os.read(0, 1)
os._exit(0 if mode == "drain" else 3)
"#,
                on_term,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn daemon fixture");
        let mut ready = [0; 6];
        child
            .stdout
            .as_mut()
            .unwrap()
            .read_exact(&mut ready)
            .unwrap();
        assert_eq!(&ready, b"ready\n");
        child
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn full_backup_coordination_stops_backs_up_then_relaunches() {
        let _fixture_guard = lock_test_exec_fixture();
        let child = backup_child("0");
        let mut supervisor = restart::Supervisor::default();
        supervisor.track("fixture".into(), child);
        let destination = std::env::temp_dir().join("sage-shell-full-backup-test.tar.gz");
        let mut backup_called = false;
        let mut relaunch_called = false;
        let (backup, relaunch) = coordinate_full_backup(
            &mut supervisor,
            &destination,
            Duration::from_secs(5),
            |path| {
                backup_called = true;
                assert_eq!(path, destination);
                Ok(())
            },
            || {
                relaunch_called = true;
                Ok("restarted")
            },
        )
        .expect("coordinate full backup");
        backup.expect("owned daemon must exit cleanly before backup");
        assert_eq!(relaunch.expect("relaunch"), "restarted");
        assert!(backup_called);
        assert!(relaunch_called);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn full_backup_skips_archive_but_relaunches_after_nonzero_exit() {
        let _fixture_guard = lock_test_exec_fixture();
        let mut supervisor = restart::Supervisor::default();
        supervisor.track("fixture".into(), backup_child("1"));
        let (backup, relaunch) = coordinate_full_backup(
            &mut supervisor,
            Path::new("unused.tar.gz"),
            Duration::from_secs(5),
            |_| panic!("must not archive after unclean shutdown"),
            || Ok("restarted"),
        )
        .expect("stop owned daemon");
        assert!(backup.unwrap_err().contains("did not stop cleanly"));
        assert_eq!(relaunch.unwrap(), "restarted");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn full_backup_timeout_leaves_drain_alive_until_observed_exit() {
        let _fixture_guard = lock_test_exec_fixture();
        let mut child = backup_child("drain");
        let pid = child.id();
        let release = child.stdin.take().unwrap();
        let mut supervisor = restart::Supervisor::default();
        supervisor.track("fixture".into(), child);
        supervisor.contact(
            "fixture",
            control::DaemonState::Ready,
            Some(pid),
            Instant::now(),
        );
        let err = coordinate_full_backup(
            &mut supervisor,
            Path::new("unused.tar.gz"),
            Duration::ZERO,
            |_| panic!("must not archive an active daemon"),
            || -> Result<(), String> { panic!("must not start a second daemon") },
        )
        .expect_err("still draining");
        assert!(err.contains("still stopping"), "{err}");
        assert_eq!(
            supervisor.unavailable(Instant::now()),
            restart::Action::Offline
        );
        assert!(supervisor.stop_owned_for_backup(Duration::ZERO).is_err());
        drop(release);
        let deadline = Instant::now() + Duration::from_secs(5);
        while supervisor.unavailable(Instant::now()) != restart::Action::Launch {
            assert!(Instant::now() < deadline, "late stop was not observed");
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            supervisor.unavailable(Instant::now()),
            restart::Action::Offline
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn full_backup_requires_the_current_owner_and_does_not_follow_a_restart() {
        use control::DaemonState::{Degraded, Draining, Ready, Starting};
        let _fixture_guard = lock_test_exec_fixture();
        let mut child = backup_child("drain");
        let pid = child.id();
        let release = child.stdin.take().unwrap();
        let mut supervisor = restart::Supervisor::default();
        supervisor.track("before".into(), child);
        let now = Instant::now();
        supervisor.contact("before", Ready, Some(pid), now);
        assert!(supervisor.backup_source_matches("before", Ready, Some(pid)));
        assert!(!supervisor.backup_source_matches("before", Ready, None));
        assert!(!supervisor.backup_source_matches("before", Ready, Some(pid + 1)));
        assert!(!supervisor.backup_source_matches("after", Ready, Some(pid)));
        assert!(!supervisor.backup_source_matches("before", Draining, Some(pid)));
        supervisor
            .stop_owned_for_backup(Duration::ZERO)
            .expect_err("still draining");
        assert!(!supervisor.backup_source_matches("before", Ready, Some(pid)));
        supervisor.contact("before", Draining, Some(pid), now);
        supervisor.contact("after", Starting, Some(pid), now);
        assert!(supervisor.stop_owned_for_backup(Duration::ZERO).is_err());
        supervisor.contact("after", Degraded, Some(pid), now);
        assert!(supervisor.backup_source_matches("after", Degraded, Some(pid)));
        drop(release);
        // A deliberate exit of the replacement must remain a stop.
        supervisor.contact("after", Draining, Some(pid), now);
        assert!(supervisor.stop_owned_for_backup(Duration::ZERO).is_err());
        assert!(!supervisor.backup_source_matches("after", Ready, Some(pid)));
        supervisor.incompatible();
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn full_backup_coordination_refuses_external_service_without_callbacks() {
        let mut supervisor = restart::Supervisor::default();
        let destination = std::env::temp_dir().join("sage-shell-full-backup-external.tar.gz");
        let error = coordinate_full_backup(
            &mut supervisor,
            &destination,
            Duration::from_secs(1),
            |_| panic!("backup must not run for external service"),
            || -> Result<(), String> { panic!("relaunch must not run for external service") },
        )
        .expect_err("external service refusal");
        assert!(error.contains("not running as a child"));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn full_backup_destination_must_be_new_and_absolute() {
        let root = std::env::temp_dir().join(format!(
            "sage-shell-full-backup-destination-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("create backup destination fixture");
        let destination = root.join("backup.tar.gz");
        assert!(new_full_backup_destination(&destination));
        let manifest = root.join("backup.tar.gz.manifest.json");
        std::fs::write(&manifest, b"prior backup").unwrap();
        assert!(!new_full_backup_destination(&destination));
        std::fs::remove_file(&manifest).unwrap();
        std::os::unix::fs::symlink(root.join("missing"), &manifest).unwrap();
        assert!(!new_full_backup_destination(&destination));
        std::fs::remove_file(manifest).unwrap();
        assert!(new_full_backup_destination(&destination));
        std::fs::write(&destination, b"existing").expect("write existing backup");
        assert!(!new_full_backup_destination(&destination));
        assert!(!new_full_backup_destination(Path::new("relative.tar.gz")));
        std::fs::remove_dir_all(root).expect("remove backup destination fixture");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn offline_picker_preserves_the_prior_choice_until_the_new_pack_can_be_used() {
        let root = std::env::temp_dir().join(format!("sage-pack-picker-{}", std::process::id()));
        let home = root.join("home");
        let selected = root.join("selected");
        let pointer = home.join("offline-pack.path");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&selected).unwrap();
        std::fs::write(&pointer, "prior pack").unwrap();
        assert!(select_offline_pack(&home, &selected).is_err());
        assert_eq!(std::fs::read_to_string(&pointer).unwrap(), "prior pack");

        // Sparse fixtures exercise the picker, not the daemon's hash validation.
        for (file, size) in [
            ("ollama-darwin.tgz", 129_037_451),
            ("llama-b9870-bin-macos-arm64.tar.gz", 11_138_009),
            ("nomic-embed-text.gguf", OFFLINE_PACK_EMBEDDING_BYTES),
            ("bge-reranker-v2-m3-Q8_0.gguf", OFFLINE_PACK_RERANKER_BYTES),
        ] {
            File::create(selected.join(file))
                .unwrap()
                .set_len(size)
                .unwrap();
        }
        let direct = home.join("offline-pack");
        std::fs::create_dir(&direct).unwrap();
        let error = select_offline_pack(&home, &selected).unwrap_err();
        assert!(error.contains("already uses"));
        assert_eq!(std::fs::read_to_string(&pointer).unwrap(), "prior pack");
        std::fs::remove_dir(direct).unwrap();
        select_offline_pack(&home, &selected).unwrap();
        assert_eq!(
            offline_pack_source_directory(&home).unwrap().unwrap(),
            selected.canonicalize().unwrap(),
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn selected_offline_pack_folder_is_persisted_without_copying_files() {
        let root = std::env::temp_dir().join(format!(
            "sage-shell-offline-pack-selected-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let home = root.join("home");
        let selected = root.join("selected pack");
        std::fs::create_dir_all(&selected).expect("create selected pack");
        std::fs::write(selected.join("model.gguf"), b"local pack").expect("write selected pack");
        save_offline_pack_source(&home, &selected).expect("save selected pack path");

        let expected = std::fs::canonicalize(&selected).expect("canonical selected pack");
        assert_eq!(
            std::fs::read_to_string(home.join("offline-pack.path")).expect("read pack path"),
            expected.to_string_lossy()
        );
        assert!(!home.join("offline-pack").exists());
        assert_eq!(
            offline_pack_source_directory(&home).expect("resolve selected pack"),
            Some(expected)
        );
        std::fs::create_dir_all(home.join("offline-pack")).expect("create direct pack folder");
        assert_eq!(
            offline_pack_source_directory(&home).expect("resolve direct pack"),
            Some(std::fs::canonicalize(home.join("offline-pack")).expect("canonical direct pack"))
        );
        std::fs::remove_dir_all(home.join("offline-pack")).expect("remove direct pack folder");

        std::fs::remove_dir_all(&selected).expect("remove selected pack");
        let error = offline_pack_source_directory(&home).expect_err("missing selected pack");
        assert!(error.contains("folder is unavailable"));
        std::fs::remove_dir_all(root).expect("remove selected pack fixture");
    }

    #[cfg(unix)]
    #[test]
    fn selected_offline_pack_folder_is_passed_to_bundled_daemon() {
        use std::os::unix::fs::PermissionsExt;
        let _fixture_guard = lock_test_exec_fixture();

        let root = std::env::temp_dir().join(format!(
            "sage-shell-offline-pack-selected-run-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let home = root.join("home");
        let selected = root.join("selected-pack");
        std::fs::create_dir_all(&selected).expect("create selected pack");
        std::fs::write(selected.join("model.gguf"), b"selected pack").expect("write selected pack");
        save_offline_pack_source(&home, &selected).expect("save selected pack path");
        let daemon = root.join("fake-sage-gui");
        std::fs::write(
            &daemon,
            b"#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$SAGE_HOME/selected-args\"\n",
        )
        .expect("write fake daemon");
        let mut permissions = std::fs::metadata(&daemon)
            .expect("stat fake daemon")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&daemon, permissions).expect("make fake daemon executable");

        assert!(provision_offline_pack_with_daemon(&daemon, &home).expect("selected provisioning"));
        let args = std::fs::read_to_string(home.join("selected-args")).expect("read selected args");
        assert!(args.contains("models\nprovision-offline\n--dir\n"));
        assert!(
            args.contains(
                &std::fs::canonicalize(&selected)
                    .expect("canonical selected pack")
                    .to_string_lossy()
                    .to_string()
            )
        );
        assert!(!home.join("offline-pack").exists());
        std::fs::remove_dir_all(root).expect("remove selected provisioning fixture");
    }

    #[cfg(unix)]
    #[test]
    fn offline_pack_provisioning_is_idempotent_and_retries_after_pack_change() {
        use std::os::unix::fs::PermissionsExt;
        let _fixture_guard = lock_test_exec_fixture();

        let home = std::env::temp_dir().join(format!(
            "sage-shell-offline-pack-run-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&home);
        let pack = home.join("offline-pack");
        std::fs::create_dir_all(&pack).expect("create pack fixture");
        std::fs::write(pack.join("model.gguf"), b"pack one").expect("write pack fixture");
        write_installed_offline_pack_artifacts(&home);
        let daemon = home.join("fake-sage-gui");
        std::fs::write(
            &daemon,
            b"#!/bin/sh\ncount=0\nif [ -f \"$SAGE_HOME/pack-calls\" ]; then count=$(cat \"$SAGE_HOME/pack-calls\"); fi\necho $((count+1)) > \"$SAGE_HOME/pack-calls\"\nprintf '%s\\n' \"$@\" > \"$SAGE_HOME/pack-args\"\n",
        )
        .expect("write fake daemon");
        let mut permissions = std::fs::metadata(&daemon)
            .expect("stat fake daemon")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&daemon, permissions).expect("make fake daemon executable");

        assert!(provision_offline_pack_with_daemon(&daemon, &home).expect("first provisioning"));
        assert_eq!(
            std::fs::read_to_string(home.join("pack-calls"))
                .expect("read call count")
                .trim(),
            "1"
        );
        let args = std::fs::read_to_string(home.join("pack-args")).expect("read fake daemon args");
        assert!(args.contains("models\nprovision-offline\n--dir\n"));
        assert!(args.contains(&pack.to_string_lossy().to_string()));
        assert!(home.join("offline-pack.installed").is_file());

        assert!(!provision_offline_pack_with_daemon(&daemon, &home).expect("idempotent skip"));
        assert_eq!(
            std::fs::read_to_string(home.join("pack-calls"))
                .expect("read call count after skip")
                .trim(),
            "1"
        );
        std::fs::write(
            &daemon,
            b"#!/bin/sh\ncount=0\nif [ -f \"$SAGE_HOME/pack-calls\" ]; then count=$(cat \"$SAGE_HOME/pack-calls\"); fi\necho $((count+1)) > \"$SAGE_HOME/pack-calls\"\nprintf '%s\\n' \"$@\" > \"$SAGE_HOME/pack-args\"\n# updated daemon\n",
        )
        .expect("update fake daemon");
        assert!(provision_offline_pack_with_daemon(&daemon, &home).expect("app-update rerun"));
        assert_eq!(
            std::fs::read_to_string(home.join("pack-calls"))
                .expect("read call count after daemon change")
                .trim(),
            "2"
        );
        std::fs::write(pack.join("model.gguf"), b"pack two changed").expect("change pack fixture");
        assert!(provision_offline_pack_with_daemon(&daemon, &home).expect("refresh changed pack"));
        assert_eq!(
            std::fs::read_to_string(home.join("pack-calls"))
                .expect("read call count after change")
                .trim(),
            "3"
        );
        std::fs::remove_dir_all(home).expect("remove pack run fixture");
    }

    #[cfg(unix)]
    #[test]
    fn offline_pack_provisioning_repairs_missing_or_truncated_artifacts() {
        use std::os::unix::fs::PermissionsExt;
        let _fixture_guard = lock_test_exec_fixture();

        let home = std::env::temp_dir().join(format!(
            "sage-shell-offline-pack-repair-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&home);
        let pack = home.join("offline-pack");
        std::fs::create_dir_all(&pack).expect("create pack fixture");
        std::fs::write(pack.join("model.gguf"), b"pack one").expect("write pack fixture");
        write_installed_offline_pack_artifacts(&home);
        let daemon = home.join("fake-sage-gui");
        std::fs::write(
            &daemon,
            b"#!/bin/sh\ncount=0\nif [ -f \"$SAGE_HOME/pack-calls\" ]; then count=$(cat \"$SAGE_HOME/pack-calls\"); fi\necho $((count+1)) > \"$SAGE_HOME/pack-calls\"\n",
        )
        .expect("write fake daemon");
        let mut permissions = std::fs::metadata(&daemon)
            .expect("stat fake daemon")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&daemon, permissions).expect("make fake daemon executable");

        assert!(provision_offline_pack_with_daemon(&daemon, &home).expect("first provisioning"));
        assert!(!provision_offline_pack_with_daemon(&daemon, &home).expect("intact skip"));
        assert_eq!(
            std::fs::read_to_string(home.join("pack-calls"))
                .expect("read first call count")
                .trim(),
            "1"
        );

        let reranker_model = home.join("models").join("bge-reranker-v2-m3-Q8_0.gguf");
        std::fs::remove_file(&reranker_model).expect("remove reranker model");
        assert!(
            provision_offline_pack_with_daemon(&daemon, &home)
                .expect("repair missing reranker model")
        );
        assert_eq!(
            std::fs::read_to_string(home.join("pack-calls"))
                .expect("read repaired call count")
                .trim(),
            "2"
        );

        write_installed_offline_pack_artifacts(&home);
        let blob = home
            .join("ollama-models")
            .join("blobs")
            .join("sha256-970aa74c0a90ef7482477cf803618e776e173c007bf957f635f1015bfcfef0e6");
        std::fs::OpenOptions::new()
            .write(true)
            .open(&blob)
            .expect("open embedding blob")
            .set_len(1)
            .expect("truncate embedding blob");
        assert!(
            provision_offline_pack_with_daemon(&daemon, &home)
                .expect("repair truncated embedding blob")
        );
        assert_eq!(
            std::fs::read_to_string(home.join("pack-calls"))
                .expect("read truncated call count")
                .trim(),
            "3"
        );
        #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
        for name in ["ollama/ollama", "llama.cpp/llama-server"] {
            let path = home.join(name);
            write_installed_offline_pack_artifacts(&home);
            assert!(!provision_offline_pack_with_daemon(&daemon, &home).expect("intact skip"));
            std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .expect("open runtime")
                .set_len(1)
                .expect("truncate runtime");
            assert!(provision_offline_pack_with_daemon(&daemon, &home).expect("repair truncation"));

            write_installed_offline_pack_artifacts(&home);
            assert!(!provision_offline_pack_with_daemon(&daemon, &home).expect("intact skip"));
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))
                .expect("strip runtime execute bits");
            assert!(provision_offline_pack_with_daemon(&daemon, &home).expect("repair mode"));
        }
        std::fs::remove_dir_all(home).expect("remove repair fixture");
    }

    #[cfg(unix)]
    #[test]
    fn offline_pack_provisioning_failure_does_not_mark_complete() {
        use std::os::unix::fs::PermissionsExt;
        let _fixture_guard = lock_test_exec_fixture();

        let home = std::env::temp_dir().join(format!(
            "sage-shell-offline-pack-fail-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&home);
        let pack = home.join("offline-pack");
        std::fs::create_dir_all(&pack).expect("create pack fixture");
        std::fs::write(pack.join("model.gguf"), b"bad pack").expect("write pack fixture");
        let daemon = home.join("fake-sage-gui");
        std::fs::write(
            &daemon,
            b"#!/bin/sh\necho 'model checksum mismatch' >&2\nexit 7\n",
        )
        .expect("write failing daemon");
        let mut permissions = std::fs::metadata(&daemon)
            .expect("stat failing daemon")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&daemon, permissions).expect("make failing daemon executable");

        let error = provision_offline_pack_with_daemon(&daemon, &home)
            .expect_err("invalid pack must fail provisioning");
        assert!(error.contains("model checksum mismatch"));
        assert!(!home.join("offline-pack.installed").exists());
        std::fs::remove_dir_all(home).expect("remove failed pack fixture");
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

    #[test]
    fn recovery_only_queries_the_webview_url_while_dashboard_attached() {
        let session = Arc::new(Mutex::new(ShellSession::default()));
        assert!(!recovery_needs_current_url(&session));
        session.lock().expect("shell session lock").attached = true;
        assert!(recovery_needs_current_url(&session));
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
        assert_eq!(
            state.pending_routes.front().unwrap(),
            "/search?agent=agent-123"
        );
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
            version_mismatch: true,
            daemon_version: Some("12.0.0-rc.10".into()),
            instance_generation: Some("gD-4TTFUwkwhDaCViUyjTC8CQD0LMErnxItv_ADZ1FA".into()),
            daemon_state: Some(control::DaemonState::Ready),
            browser_origin: Some(Box::new(Url::parse("http://127.0.0.1:8080").unwrap())),
            startup_proof: Some("expected".into()),
        };
        let missing = control::StatusError::Incompatible {
            message: "version skew".into(),
            version_mismatch: true,
            daemon_version: Some("12.0.0-rc.10".into()),
            instance_generation: Some("gD-4TTFUwkwhDaCViUyjTC8CQD0LMErnxItv_ADZ1FA".into()),
            daemon_state: Some(control::DaemonState::Ready),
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
            attach_existing_since: None,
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

    #[test]
    fn pre_control_lock_holder_surfaces_incompatible_after_timeout() {
        let start = Instant::now();
        let attempt = LaunchAttempt {
            expected_proof: "expected".into(),
            child: None,
            attach_existing: true,
            attach_existing_since: Some(start),
        };
        assert!(!attempt.existing_lock_without_control(start + Duration::from_secs(4)));
        assert!(attempt.existing_lock_without_control(start + Duration::from_secs(5)));
    }
}
