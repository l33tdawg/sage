use objc2::available;
use objc2::rc::Retained;
use objc2::runtime::NSObject;
use objc2_foundation::{MainThreadMarker, NSArray, NSObjectNSKeyValueCoding, ns_string};
use objc2_web_kit::WKWebViewConfiguration;
use std::ffi::CString;
use std::io;
use std::os::raw::c_char;

const BLOCKED_PROXY_HOST: &str = "127.0.0.1";
const BLOCKED_PROXY_PORT: &str = "9";

pub(super) const ACTIVE_LOG_MARKER: &str =
    "native-shell: WebKit non-loopback network confinement active";

#[link(name = "Network", kind = "framework")]
unsafe extern "C" {
    fn nw_endpoint_create_host(hostname: *const c_char, port: *const c_char) -> *mut NSObject;
    fn nw_proxy_config_create_http_connect(
        proxy_endpoint: *const NSObject,
        proxy_tls_options: *mut NSObject,
    ) -> *mut NSObject;
    fn nw_proxy_config_set_failover_allowed(proxy_config: *const NSObject, allowed: bool);
    fn nw_proxy_config_get_failover_allowed(proxy_config: *const NSObject) -> bool;
}

fn blocked_proxy() -> io::Result<Retained<NSObject>> {
    let host = CString::new(BLOCKED_PROXY_HOST)
        .map_err(|_| io::Error::other("invalid blocked WebKit proxy host"))?;
    let port = CString::new(BLOCKED_PROXY_PORT)
        .map_err(|_| io::Error::other("invalid blocked WebKit proxy port"))?;
    // SAFETY: Both strings are NUL-terminated for the duration of the call.
    // Network.framework returns retained objects, which Retained takes over.
    unsafe {
        let endpoint_raw = nw_endpoint_create_host(host.as_ptr(), port.as_ptr());
        let endpoint = Retained::from_raw(endpoint_raw)
            .ok_or_else(|| io::Error::other("failed to create blocked WebKit proxy endpoint"))?;
        let proxy_raw =
            nw_proxy_config_create_http_connect(Retained::as_ptr(&endpoint), std::ptr::null_mut());
        let proxy = Retained::from_raw(proxy_raw)
            .ok_or_else(|| io::Error::other("failed to create blocked WebKit proxy config"))?;
        // Never fall back to a direct connection when the loopback proxy is
        // unavailable; that would defeat the native shell's egress boundary.
        nw_proxy_config_set_failover_allowed(Retained::as_ptr(&proxy), false);
        Ok(proxy)
    }
}

/// Build a WKWebView configuration whose Networking XPC cannot reach
/// non-loopback hosts. The native shell renders only loopback CEREBRUM and
/// bundled resources, so external WebView traffic is never required.
pub(super) fn configuration() -> io::Result<Option<Retained<WKWebViewConfiguration>>> {
    if !available!(macos = 14.0) {
        return Ok(None);
    }
    let mtm = MainThreadMarker::new()
        .ok_or_else(|| io::Error::other("WebKit configuration must be built on the main thread"))?;
    let proxy = blocked_proxy()?;
    // SAFETY: WKWebViewConfiguration::new and websiteDataStore must run on the
    // main thread, which MainThreadMarker enforces. KVC uses the public
    // macOS 14+ WKWebsiteDataStore.proxyConfigurations property.
    unsafe {
        let configuration = WKWebViewConfiguration::new(mtm);
        let data_store = configuration.websiteDataStore();
        let proxies: Retained<NSArray<NSObject>> = NSArray::arrayWithObject(&proxy);
        data_store.setValue_forKey(Some(&proxies), ns_string!("proxyConfigurations"));
        let configured = data_store
            .valueForKey(ns_string!("proxyConfigurations"))
            .ok_or_else(|| io::Error::other("WKWebsiteDataStore rejected proxy confinement"))?;
        let configured = configured
            .downcast_ref::<NSArray>()
            .ok_or_else(|| io::Error::other("WKWebsiteDataStore returned an invalid proxy list"))?;
        if configured.count() != 1 {
            return Err(io::Error::other(
                "WKWebsiteDataStore retained an unexpected proxy configuration",
            ));
        }
        let configured_proxy = configured.objectAtIndex(0);
        let pointer = Retained::as_ptr(&configured_proxy).cast::<NSObject>();
        if nw_proxy_config_get_failover_allowed(pointer) {
            return Err(io::Error::other(
                "WKWebsiteDataStore proxy allowed direct failover",
            ));
        }
        Ok(Some(configuration))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocked_webkit_proxy_never_allows_direct_failover() {
        if !available!(macos = 14.0) {
            return;
        }
        let proxy = blocked_proxy().expect("blocked proxy");
        let failover = unsafe { nw_proxy_config_get_failover_allowed(Retained::as_ptr(&proxy)) };
        assert!(!failover);
    }
}
