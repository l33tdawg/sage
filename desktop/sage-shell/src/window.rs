use tauri::{Manager, Runtime, WebviewWindowBuilder};

const SIZE: (f64, f64) = (1440., 900.);
const MIN_SIZE: (f64, f64) = (720., 520.);

#[cfg(target_os = "macos")]
#[allow(dead_code)] // The Explorer example uses only the combined builder.
pub fn startup(app: &tauri::App) -> tauri::Result<tauri::Window> {
    tauri::WindowBuilder::new(app, "main")
        .title("SAGE")
        .title_bar_style(tauri::TitleBarStyle::Overlay)
        .hidden_title(true)
        .inner_size(SIZE.0, SIZE.1)
        .min_inner_size(MIN_SIZE.0, MIN_SIZE.1)
        .prevent_overflow()
        .center()
        .build()
}

// Keep the native Explorer journey on the same window defaults as the desktop app.
#[cfg_attr(target_os = "macos", allow(dead_code))]
pub fn dashboard<R: Runtime, M: Manager<R>>(
    builder: WebviewWindowBuilder<'_, R, M>,
) -> WebviewWindowBuilder<'_, R, M> {
    builder
        .inner_size(SIZE.0, SIZE.1)
        .min_inner_size(MIN_SIZE.0, MIN_SIZE.1)
        .prevent_overflow()
        .center()
        // Windows otherwise maps bundled assets to http://tauri.localhost,
        // while the fail-closed navigation policy pins the secure asset
        // origin. This setting makes the builder and policy agree.
        .use_https_scheme(true)
        .devtools(cfg!(debug_assertions))
}
