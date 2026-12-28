use block2::RcBlock;
use objc2::rc::Retained;
use objc2::runtime::NSObject;
use objc2::{MainThreadOnly, available};
use objc2_foundation::{
    MainThreadMarker, NSArray, NSDate, NSDefaultRunLoopMode, NSError, NSObjectNSKeyValueCoding,
    NSRunLoop, NSString, ns_string,
};
use objc2_web_kit::{
    WKContentRuleList, WKContentRuleListStore, WKUserContentController, WKUserScript,
    WKUserScriptInjectionTime, WKWebViewConfiguration,
};
use std::cell::RefCell;
use std::ffi::CString;
use std::io;
use std::os::raw::c_char;
use std::rc::Rc;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

const BLOCKED_PROXY_HOST: &str = "127.0.0.1";
const BLOCKED_PROXY_PORT: &str = "9";
const CONTENT_RULE_IDENTIFIER: &str = "dev.sage.native-shell.egress-v1";
const CONTENT_RULE_TIMEOUT: Duration = Duration::from_secs(5);
const CONTENT_RULE_POLL_INTERVAL: f64 = 0.05;

pub(super) const ACTIVE_LOG_MARKER: &str =
    "native-shell: WebKit non-loopback network confinement active";
pub(super) const CONTENT_RULE_ACTIVE_LOG_MARKER: &str =
    "native-shell: WebKit non-loopback content rule active";

// Defense-in-depth against WebRTC ICE/STUN UDP & DNS leaks (H2):
// WKContentRuleList and HTTP CONNECT proxy confinement do not govern UDP/ICE.
// Freeze and disable WebRTC constructors across every frame before page script
// runs so local web content cannot initiate direct UDP/ICE probes.
const DISABLE_WEBRTC_SCRIPT: &str = r#"(function(){
  const blocked = ["RTCPeerConnection", "webkitRTCPeerConnection", "RTCDataChannel", "RTCSessionDescription", "RTCIceCandidate"];
  for (const name of blocked) {
    try {
      Object.defineProperty(globalThis, name, {
        value: undefined,
        writable: false,
        configurable: false,
        enumerable: false,
      });
    } catch (_) {}
  }
})();"#;

// WKContentRuleList is available on every supported macOS version (12+) while
// WKWebsiteDataStore.proxyConfigurations starts at 14.0. Block remote web
// resource loads before evaluation and then whitelist only the loopback origins
// the dashboard can use. On macOS the bundled recovery UI uses the non-HTTP
// tauri://localhost scheme, so https?://tauri.localhost is excluded here too.
const CONTENT_RULE_LIST: &str = r#"[
  {
    "trigger": {
      "url-filter": "^https?://"
    },
    "action": {"type": "block"}
  },
  {
    "trigger": {
      "url-filter": "^wss?://"
    },
    "action": {"type": "block"}
  },
  {
    "trigger": {
      "url-filter": "^https?://127\\.0\\.0\\.1(:[0-9]+)?/",
      "resource-type": ["document", "image", "style-sheet", "script", "font", "raw", "svg-document", "media", "popup", "ping", "fetch", "websocket"]
    },
    "action": {"type": "ignore-previous-rules"}
  },
  {
    "trigger": {
      "url-filter": "^https?://localhost(:[0-9]+)?/",
      "resource-type": ["document", "image", "style-sheet", "script", "font", "raw", "svg-document", "media", "popup", "ping", "fetch", "websocket"]
    },
    "action": {"type": "ignore-previous-rules"}
  },
  {
    "trigger": {
      "url-filter": "^https?://\\[::1\\](:[0-9]+)?/",
      "resource-type": ["document", "image", "style-sheet", "script", "font", "raw", "svg-document", "media", "popup", "ping", "fetch", "websocket"]
    },
    "action": {"type": "ignore-previous-rules"}
  },
  {
    "trigger": {
      "url-filter": "^wss?://127\\.0\\.0\\.1(:[0-9]+)?/",
      "resource-type": ["websocket", "raw", "fetch"]
    },
    "action": {"type": "ignore-previous-rules"}
  },
  {
    "trigger": {
      "url-filter": "^wss?://localhost(:[0-9]+)?/",
      "resource-type": ["websocket", "raw", "fetch"]
    },
    "action": {"type": "ignore-previous-rules"}
  },
  {
    "trigger": {
      "url-filter": "^wss?://\\[::1\\](:[0-9]+)?/",
      "resource-type": ["websocket", "raw", "fetch"]
    },
    "action": {"type": "ignore-previous-rules"}
  }
]"#;

pub(super) struct ConfinedWebView {
    pub(super) configuration: Retained<WKWebViewConfiguration>,
    pub(super) proxy_active: bool,
}

#[link(name = "Network", kind = "framework")]
unsafe extern "C" {
    fn nw_endpoint_create_host(hostname: *const c_char, port: *const c_char) -> *mut NSObject;
}

type CreateHttpConnect = unsafe extern "C" fn(*const NSObject, *mut NSObject) -> *mut NSObject;
type SetFailoverAllowed = unsafe extern "C" fn(*const NSObject, bool);
type GetFailoverAllowed = unsafe extern "C" fn(*const NSObject) -> bool;

struct ProxyApi {
    create_http_connect: CreateHttpConnect,
    set_failover_allowed: SetFailoverAllowed,
    get_failover_allowed: GetFailoverAllowed,
}

// The v12 production bundle starts at macOS 26, where these three
// Network.framework functions are available. Keep resolving them after the
// runtime availability check so the same shell source also launches for v11
// bridge/preview builds on macOS 12/13, which v12 no longer supports.
static PROXY_API: OnceLock<Result<ProxyApi, String>> = OnceLock::new();

fn proxy_api() -> io::Result<&'static ProxyApi> {
    PROXY_API
        .get_or_init(|| {
            let resolve = |name: &str| -> Result<*mut libc::c_void, String> {
                let symbol =
                    CString::new(name).map_err(|_| format!("invalid proxy symbol name: {name}"))?;
                // SAFETY: RTLD_DEFAULT searches the already-linked
                // Network.framework for the exact requested C symbol.
                let pointer = unsafe { libc::dlsym(libc::RTLD_DEFAULT, symbol.as_ptr()) };
                if pointer.is_null() {
                    return Err(format!(
                        "required Network.framework proxy symbol is unavailable: {name}"
                    ));
                }
                Ok(pointer)
            };
            let create = resolve("nw_proxy_config_create_http_connect")?;
            let set_failover = resolve("nw_proxy_config_set_failover_allowed")?;
            let get_failover = resolve("nw_proxy_config_get_failover_allowed")?;
            // SAFETY: Each non-null address was resolved from the exact named
            // Network.framework C function and is stored with its matching ABI.
            Ok(unsafe {
                ProxyApi {
                    create_http_connect: std::mem::transmute::<
                        *mut libc::c_void,
                        CreateHttpConnect,
                    >(create),
                    set_failover_allowed: std::mem::transmute::<
                        *mut libc::c_void,
                        SetFailoverAllowed,
                    >(set_failover),
                    get_failover_allowed: std::mem::transmute::<
                        *mut libc::c_void,
                        GetFailoverAllowed,
                    >(get_failover),
                }
            })
        })
        .as_ref()
        .map_err(|message| io::Error::other(message.clone()))
}

fn blocked_proxy() -> io::Result<Retained<NSObject>> {
    let api = proxy_api()?;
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
            (api.create_http_connect)(Retained::as_ptr(&endpoint), std::ptr::null_mut());
        let proxy = Retained::from_raw(proxy_raw)
            .ok_or_else(|| io::Error::other("failed to create blocked WebKit proxy config"))?;
        // Never fall back to a direct connection when the loopback proxy is
        // unavailable; that would defeat the native shell's egress boundary.
        (api.set_failover_allowed)(Retained::as_ptr(&proxy), false);
        Ok(proxy)
    }
}

fn proxy_failover_allowed(proxy: *const NSObject) -> io::Result<bool> {
    let api = proxy_api()?;
    // SAFETY: proxy is a live Network.framework proxy configuration object.
    Ok(unsafe { (api.get_failover_allowed)(proxy) })
}

pub(super) struct PendingRule {
    compiled: Rc<RefCell<Option<io::Result<Retained<WKContentRuleList>>>>>,
    deadline: Instant,
    mtm: MainThreadMarker,
}

// Compilation is asynchronous. Let it overlap supervisor and WebKit data
// store setup, but never hand out a configuration before installing the rule.
pub(super) fn begin_content_rule() -> io::Result<PendingRule> {
    let mtm = MainThreadMarker::new()
        .ok_or_else(|| io::Error::other("WebKit configuration must be built on the main thread"))?;
    let store = unsafe { WKContentRuleListStore::defaultStore(mtm) }
        .ok_or_else(|| io::Error::other("WKContentRuleListStore is unavailable"))?;
    let identifier = NSString::from_str(CONTENT_RULE_IDENTIFIER);
    let encoded = NSString::from_str(CONTENT_RULE_LIST);
    let compiled = Rc::new(RefCell::new(None));
    let result_slot = Rc::clone(&compiled);
    let completion = RcBlock::new(
        move |rule_list: *mut WKContentRuleList, error: *mut NSError| {
            let result = if rule_list.is_null() {
                let detail = if error.is_null() {
                    "content rule compilation returned no rule list".to_string()
                } else {
                    // SAFETY: WebKit supplied a non-null NSError valid for this callback.
                    let error = unsafe { &*error };
                    format!(
                        "content rule compilation failed: {} (code {})",
                        error.localizedDescription(),
                        error.code()
                    )
                };
                Err(io::Error::other(detail))
            } else {
                // SAFETY: Retain the callback-owned object before WebKit
                // releases it when this completion handler returns.
                unsafe { Retained::retain(rule_list) }
                    .ok_or_else(|| io::Error::other("failed to retain WebKit content rule list"))
            };
            *result_slot.borrow_mut() = Some(result);
        },
    );
    let deadline = Instant::now() + CONTENT_RULE_TIMEOUT;
    // SAFETY: The store and completion block run on the main thread.
    unsafe {
        store.compileContentRuleListForIdentifier_encodedContentRuleList_completionHandler(
            Some(&identifier),
            Some(&encoded),
            Some(&completion),
        );
    }
    Ok(PendingRule {
        compiled,
        deadline,
        mtm,
    })
}

fn content_rule_list(pending: PendingRule) -> io::Result<Retained<WKContentRuleList>> {
    let PendingRule {
        compiled, deadline, ..
    } = pending;
    let run_loop = NSRunLoop::currentRunLoop();
    // SAFETY: Foundation exports a process-lifetime constant for the default mode.
    let mode = unsafe { NSDefaultRunLoopMode };
    loop {
        if let Some(result) = compiled.borrow_mut().take() {
            return result;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "timed out compiling WebKit egress content rule",
            ));
        }
        // runUntilDate keeps waiting even after WebKit delivers its result.
        // Process one source, then check completion and the original deadline.
        let wait = remaining.as_secs_f64().min(CONTENT_RULE_POLL_INTERVAL);
        let until = NSDate::dateWithTimeIntervalSinceNow(wait);
        if !run_loop.runMode_beforeDate(mode, &until) {
            // A mode without input sources returns immediately. Avoid a busy loop.
            std::thread::sleep(remaining.min(Duration::from_millis(5)));
        }
    }
}

fn install_content_rule(
    configuration: &WKWebViewConfiguration,
    pending: PendingRule,
) -> io::Result<()> {
    let mtm = pending.mtm;
    let rule = content_rule_list(pending)?;
    // SAFETY: Both the configuration and its user content controller are
    // main-thread WKWebView objects and the rule/script are retained through install.
    let controller: Retained<WKUserContentController> =
        unsafe { configuration.userContentController() };
    let source = NSString::from_str(DISABLE_WEBRTC_SCRIPT);
    let webrtc_script = unsafe {
        WKUserScript::initWithSource_injectionTime_forMainFrameOnly(
            WKUserScript::alloc(mtm),
            &source,
            WKUserScriptInjectionTime::AtDocumentStart,
            false,
        )
    };
    unsafe {
        controller.addContentRuleList(&rule);
        controller.addUserScript(&webrtc_script);
    }
    Ok(())
}

/// Build a WKWebView configuration whose web content cannot reach non-loopback
/// hosts. All supported macOS versions receive the engine-enforced content
/// rule; macOS 14+ also receives the failover-disabled loopback proxy policy.
pub(super) fn configuration(pending: PendingRule) -> io::Result<ConfinedWebView> {
    let mtm = pending.mtm;
    // SAFETY: WKWebViewConfiguration::new and websiteDataStore must run on the
    // main thread, which MainThreadMarker enforces. KVC uses the public
    // macOS 14+ WKWebsiteDataStore.proxyConfigurations property.
    let configuration = unsafe { WKWebViewConfiguration::new(mtm) };
    let mut proxy_active = false;
    if available!(macos = 14.0) {
        let proxy = blocked_proxy()?;
        // SAFETY: Main-thread configuration and proxy objects are obtained
        // above. Reading the property back verifies WebKit retained the policy.
        unsafe {
            let data_store = configuration.websiteDataStore();
            let proxies: Retained<NSArray<NSObject>> = NSArray::arrayWithObject(&proxy);
            data_store.setValue_forKey(Some(&proxies), ns_string!("proxyConfigurations"));
            let configured = data_store
                .valueForKey(ns_string!("proxyConfigurations"))
                .ok_or_else(|| io::Error::other("WKWebsiteDataStore rejected proxy confinement"))?;
            let configured = configured.downcast_ref::<NSArray>().ok_or_else(|| {
                io::Error::other("WKWebsiteDataStore returned an invalid proxy list")
            })?;
            if configured.count() != 1 {
                return Err(io::Error::other(
                    "WKWebsiteDataStore retained an unexpected proxy configuration",
                ));
            }
            let configured_proxy = configured.objectAtIndex(0);
            let pointer = Retained::as_ptr(&configured_proxy).cast::<NSObject>();
            if proxy_failover_allowed(pointer)? {
                return Err(io::Error::other(
                    "WKWebsiteDataStore proxy allowed direct failover",
                ));
            }
            proxy_active = true;
        }
    }
    install_content_rule(&configuration, pending)?;
    Ok(ConfinedWebView {
        configuration,
        proxy_active,
    })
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
        assert!(!proxy_failover_allowed(Retained::as_ptr(&proxy)).expect("proxy failover state"));
    }

    #[test]
    fn content_rule_blocks_remote_web_and_websocket_loads_but_allows_loopback() {
        let rules: serde_json::Value =
            serde_json::from_str(CONTENT_RULE_LIST).expect("valid content rule JSON");
        let rules = rules.as_array().expect("rule array");
        assert_eq!(rules.len(), 8);
        assert_eq!(rules[0]["action"]["type"], "block");
        assert_eq!(rules[0]["trigger"]["url-filter"], "^https?://");
        assert!(rules[0]["trigger"].get("resource-type").is_none());
        assert_eq!(rules[1]["action"]["type"], "block");
        assert_eq!(rules[1]["trigger"]["url-filter"], "^wss?://");
        assert!(rules[1]["trigger"].get("resource-type").is_none());
        let ignored: Vec<&str> = rules
            .iter()
            .filter(|rule| rule["action"]["type"] == "ignore-previous-rules")
            .filter_map(|rule| rule["trigger"]["url-filter"].as_str())
            .collect();
        assert!(
            ignored
                .iter()
                .any(|filter| filter.contains("127\\.0\\.0\\.1"))
        );
        assert!(ignored.iter().any(|filter| filter.contains("localhost")));
        assert!(ignored.iter().any(|filter| filter.contains("\\[::1\\]")));
        assert!(
            !ignored
                .iter()
                .any(|filter| filter.contains("tauri\\.localhost"))
        );
        assert!(DISABLE_WEBRTC_SCRIPT.contains("RTCPeerConnection"));
        assert!(DISABLE_WEBRTC_SCRIPT.contains("webkitRTCPeerConnection"));
        assert!(DISABLE_WEBRTC_SCRIPT.contains("RTCDataChannel"));
    }
}
