//! The Mac window owns Help until a confined WebView has a document to show.
use std::ffi::c_void;
use std::sync::Mutex;
use std::thread::Thread;
use tauri::{AppHandle, Manager, Runtime, Webview, Window};

type Build<R> = Box<dyn FnOnce(&Window<R>) + Send>;
struct Pending<R: Runtime> {
    build: Option<Build<R>>,
    starting_seen: bool,
}

pub fn defer(
    app: &AppHandle,
    supervisor: Thread,
    build: impl FnOnce(&Window) -> Result<(), Box<dyn std::error::Error>> + Send + 'static,
) {
    let run = move |frame: &Window| {
        if let Err(error) = build(frame) {
            eprintln!("SAGE shell: could not prepare the dashboard: {error}");
            // Re-resolve "main" after build() because content-rule compilation
            // pumps AppKit and the user may have closed the window before failure.
            if let Some(live) = frame.app_handle().get_window("main")
                && let Ok(ptr) = live.ns_window()
            {
                // SAFETY: live was just resolved on the main thread.
                unsafe { sage_startup_failed(ptr) };
            }
            return;
        }
        // Re-read the current status and pin. Don't replay the observation
        // that triggered construction: the daemon may have restarted.
        supervisor.unpark();
    };
    app.manage(Mutex::new(Pending {
        build: Some(Box::new(run)),
        starting_seen: false,
    }));
}

// Native Help already handles Starting. Give it the first poll while the
// daemon starts, but prepare web recovery on the next poll even if startup
// stalls. Every other state needs the web view immediately.
pub fn request<R: Runtime>(app: &AppHandle<R>, starting: bool) {
    let Some(pending) = app.try_state::<Mutex<Pending<R>>>() else {
        // Setup will unpark the supervisor when the native window is ready.
        return;
    };
    let build = {
        let mut state = pending.lock().expect("startup builder lock");
        if starting && !state.starting_seen {
            state.starting_seen = true;
            return;
        }
        state.build.take()
    };
    let Some(build) = build else {
        return;
    };
    let handle = app.clone();
    let _ = app.run_on_main_thread(move || {
        if let Some(frame) = handle.get_window("main") {
            build(&frame);
        }
    });
}

unsafe extern "C" {
    fn sage_startup_show(window: *mut c_void) -> bool;
    fn sage_startup_failed(window: *mut c_void);
    fn sage_startup_attach(webview: *mut c_void);
    fn sage_startup_finish(webview: *mut c_void);
}

pub fn show(frame: &Window) -> Result<(), Box<dyn std::error::Error>> {
    // SAFETY: setup owns the live NSWindow on the main thread.
    if unsafe { sage_startup_show(frame.ns_window()?) } {
        Ok(())
    } else {
        Err(std::io::Error::other("cannot display SAGE startup help").into())
    }
}

pub fn attach(view: &Webview) -> tauri::Result<()> {
    // SAFETY: with_webview lends the live WKWebView (an NSView) on the
    // main thread. No pointer is retained after returning.
    view.with_webview(|inner| unsafe { sage_startup_attach(inner.inner()) })
}

pub fn finish(view: &Webview) {
    // SAFETY: same lifetime and thread as attach. Does nothing on later loads.
    let _ = view.with_webview(|inner| unsafe { sage_startup_finish(inner.inner()) });
}
