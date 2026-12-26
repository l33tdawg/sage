use tauri::{Manager, Runtime, WebviewWindowBuilder};

// Keep the native Explorer journey on the same window defaults as the desktop app.
pub fn dashboard<R: Runtime, M: Manager<R>>(
    builder: WebviewWindowBuilder<'_, R, M>,
) -> WebviewWindowBuilder<'_, R, M> {
    builder
        .inner_size(1180.0, 800.0)
        .min_inner_size(720.0, 520.0)
        // Windows otherwise maps bundled assets to http://tauri.localhost,
        // while the fail-closed navigation policy pins the secure asset
        // origin. This setting makes the builder and policy agree.
        .use_https_scheme(true)
        .devtools(cfg!(debug_assertions))
}
