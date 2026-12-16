import Cocoa
import WebKit

// An offscreen window keeps layout and animation frames active without taking
// focus from the operator. Do not reuse the installed application's web data.
final class Result: NSObject, WKScriptMessageHandler {
    func userContentController(_ controller: WKUserContentController, didReceive message: WKScriptMessage) {
        guard let result = message.body as? String else { exit(1) }
        print(result)
        fflush(stdout)
        if quorum {
            if result == "ready" || result.hasPrefix("voting ") { return }
            exit(result.hasPrefix("verified ") ? 0 : 1)
        }
        if result.hasPrefix("Checking: ") || result.hasPrefix("Retention: ") || result.hasPrefix("ATLAS ") { return }
        exit(result == "PASS: Explorer WebKit" ? 0 : 1)
    }
}

let app = NSApplication.shared
app.setActivationPolicy(.prohibited)
let config = WKWebViewConfiguration()
config.websiteDataStore = .nonPersistent()
let scripts = config.userContentController
scripts.add(Result(), name: "result")
scripts.addUserScript(WKUserScript(source: """
    localStorage.setItem("sage-help-dismissed","1");
    window.addEventListener("error", e => {
        if (e.message) webkit.messageHandlers.result.postMessage("Error: " + e.message);
    });
    """, injectionTime: .atDocumentStart, forMainFrameOnly: true))
let quorum = CommandLine.arguments.dropFirst(2).first == "--quorum"
let profile = CommandLine.arguments.dropFirst(2).first == "--atlas-profile"
let recovery = CommandLine.arguments[1] == "--recovery"
let path = quorum ? "testdata/explorer-quorum.js" : recovery ? "testdata/recovery.js" : (profile ? "testdata/atlas-profile.js" : "testdata/explorer.js")
let test = try String(contentsOfFile: path, encoding: .utf8)
scripts.addUserScript(WKUserScript(source: test, injectionTime: profile ? .atDocumentStart : .atDocumentEnd, forMainFrameOnly: true))
let rect = NSRect(x: 0, y: 0, width: profile ? 1440 : 1180, height: profile ? 960 : 780)
let window = NSWindow(contentRect: rect, styleMask: [.borderless], backing: .buffered, defer: false)
// Live activity intentionally disconnects in hidden documents. Keep the
// quorum run visible without making it key or activating this process.
window.alphaValue = quorum ? 1 : 0
let view = WKWebView(frame: rect, configuration: config)
view.pageZoom = profile ? 1 : 2
window.contentView = view
if quorum {
    window.center()
    window.orderFrontRegardless()
} else {
    window.orderBack(nil)
}
if profile {
    print("WebKit \(Bundle(for: WKWebView.self).object(forInfoDictionaryKey: "CFBundleVersion") ?? "unknown") · scale \(window.backingScaleFactor) · screen maximum \(window.screen?.maximumFramesPerSecond ?? 0) Hz")
}
if recovery {
    let page = URL(fileURLWithPath: "../desktop/sage-shell/ui/index.html").standardizedFileURL
    var parts = URLComponents(url: page, resolvingAgainstBaseURL: false)!
    parts.fragment = "locked"
    view.loadFileURL(parts.url!, allowingReadAccessTo: page.deletingLastPathComponent())
} else {
    view.load(URLRequest(url: URL(string: CommandLine.arguments[1])!))
}
DispatchQueue.main.asyncAfter(deadline: .now() + (profile ? 35 : 90)) {
    print("FAIL: WebKit timed out")
    exit(1)
}
app.run()
