// Inspect only the disposable shell process supplied by the macOS LaunchServices
// harness. This program never searches for or controls the operator's SAGE app.
import AppKit
import ApplicationServices
import Foundation

func fail(_ message: String) -> Never {
    FileHandle.standardError.write(Data((message + "\n").utf8))
    exit(1)
}

func attribute(_ element: AXUIElement, _ key: String) -> AnyObject? {
    var result: CFTypeRef?
    guard AXUIElementCopyAttributeValue(element, key as CFString, &result) == .success else {
        return nil
    }
    return result
}

func writeJSON(_ object: [String: Any]) {
    do {
        let data = try JSONSerialization.data(withJSONObject: object, options: [.sortedKeys])
        FileHandle.standardOutput.write(data)
        FileHandle.standardOutput.write(Data([0x0a]))
    } catch {
        fail("Could not encode result JSON: \(error)")
    }
}

func waitUntil(_ deadline: Date, _ condition: () -> Bool) -> Bool {
    repeat {
        if condition() { return true }
        RunLoop.current.run(until: Date().addingTimeInterval(0.05))
    } while Date() < deadline
    return condition()
}

let args = CommandLine.arguments
guard args.count >= 4, ["route", "warm", "reopen"].contains(args[1]), let pid = pid_t(args[2]), pid > 0 else {
    fail("usage: launchservices-ax route|warm|reopen <pid> <executable> ...")
}
let executable = URL(fileURLWithPath: args[3]).resolvingSymlinksInPath()
guard executable.path.contains("/sage-native-shell-macos-runtime."),
      executable.path.hasSuffix(".app/Contents/MacOS/sage-shell") else {
    fail("Expected a disposable runtime shell executable")
}
let registration = Date().addingTimeInterval(5)
while NSRunningApplication(processIdentifier: pid)?.executableURL == nil, Date() < registration {
    RunLoop.current.run(until: Date().addingTimeInterval(0.1))
}
guard let app = NSRunningApplication(processIdentifier: pid),
      app.executableURL?.resolvingSymlinksInPath().path == executable.path else {
    fail("Could not confirm the disposable shell process")
}
guard AXIsProcessTrusted() else {
    fail("Accessibility inspection unavailable")
}

let root = AXUIElementCreateApplication(pid)
AXUIElementSetMessagingTimeout(root, 2)
AXUIElementSetAttributeValue(root, "AXEnhancedUserInterface" as CFString, kCFBooleanTrue)

func visibleWindow() -> AXUIElement? {
    if let windows = attribute(root, kAXWindowsAttribute) as? [AXUIElement],
       let window = windows.first {
        return window
    }
    if let raw = attribute(root, kAXFocusedWindowAttribute),
       CFGetTypeID(raw) == AXUIElementGetTypeID() {
        return (raw as! AXUIElement)
    }
    return nil
}

func search(_ subtree: AXUIElement?, _ visitor: (AXUIElement, String) -> Bool) -> Bool {
    guard let subtree else { return false }
    var seen = 0
    var found = false
    func walk(_ element: AXUIElement, _ depth: Int) {
        guard !found, depth < 45, seen < 3_000 else { return }
        seen += 1
        let role = attribute(element, kAXRoleAttribute) as? String ?? ""
        if !visitor(element, role) {
            found = true
            return
        }
        if role == kAXMenuBarRole { return }
        if let children = attribute(element, kAXChildrenAttribute) as? [AXUIElement] {
            for child in children {
                walk(child, depth + 1)
            }
        }
    }
    walk(subtree, 0)
    return found
}

func labels(_ element: AXUIElement) -> [String] {
    [kAXTitleAttribute, kAXDescriptionAttribute].compactMap { attribute(element, $0) as? String }
}

func pageHeading(in window: AXUIElement?) -> String? {
    var heading: String?
    _ = search(window) { element, role in
        guard role == kAXHeadingRole else { return true }
        let value = attribute(element, kAXValueAttribute) as? String ?? ""
        for candidate in labels(element) + [value] where candidate.hasPrefix("CEREBRUM - ") {
            heading = candidate
            return false
        }
        return true
    }
    return heading
}

func bounds(_ element: AXUIElement) -> CGRect? {
    var origin = CGPoint.zero
    var size = CGSize.zero
    guard let position = attribute(element, kAXPositionAttribute),
          CFGetTypeID(position) == AXValueGetTypeID(),
          AXValueGetValue(position as! AXValue, .cgPoint, &origin),
          let dimensions = attribute(element, kAXSizeAttribute),
          CFGetTypeID(dimensions) == AXValueGetTypeID(),
          AXValueGetValue(dimensions as! AXValue, .cgSize, &size),
          size.width > 0, size.height > 0 else { return nil }
    return CGRect(origin: origin, size: size)
}

func agentFilter(in window: AXUIElement?) -> String? {
    guard let window else { return nil }
    var value: String?
    var applied: AXUIElement?
    _ = search(window) { element, role in
        if role == kAXGroupRole, labels(element).contains("Applied filters") {
            applied = element
        }
        guard role == kAXPopUpButtonRole, labels(element).contains("Filter memories by agent") else { return true }
        value = attribute(element, kAXValueAttribute) as? String ?? ""
        return false
    }
    // Expanded Search has its own clear button. Never use it to mask a
    // mismatched popup. Only collapsed Search renders the Applied filters group.
    if let value { return value }
    guard let applied, let frame = bounds(window) else { return nil }
    let prefix = "Clear agent filter: "
    _ = search(applied) { element, role in
        guard role == kAXButtonRole,
              let label = labels(element).first(where: { $0.hasPrefix(prefix) }),
              let button = bounds(element), frame.intersects(button) else { return true }
        value = String(label.dropFirst(prefix.count))
        return false
    }
    return value
}

func pressCloseSetup() -> Bool {
    var pressed = false
    _ = search(visibleWindow()) { element, role in
        guard role == kAXButtonRole,
              attribute(element, kAXTitleAttribute) as? String == "Close setup" else {
            return true
        }
        pressed = AXUIElementPerformAction(element, kAXPressAction as CFString) == .success
        return !pressed
    }
    return pressed
}

func expectedAgent(_ raw: String?) -> String? {
    guard let raw, !raw.isEmpty, raw != "-" else { return nil }
    return raw
}

if args[1] == "route" {
    guard args.count == 7, let requireFocus = Bool(args[6]) else {
        fail("usage: launchservices-ax route <pid> <executable> <heading> <agent|-> <focus:true|false>")
    }
    let heading = args[4]
    let filter = expectedAgent(args[5])
    let deadline = Date().addingTimeInterval(15)
    var dismissedSetup = false
    var matched = false
    var lastHeading = ""
    var lastFilter = ""
    var lastFrontmost: pid_t = 0
    repeat {
        if !dismissedSetup, pressCloseSetup() {
            dismissedSetup = true
            RunLoop.current.run(until: Date().addingTimeInterval(0.25))
        }
        let window = visibleWindow()
        lastHeading = pageHeading(in: window) ?? ""
        lastFilter = filter == nil ? "" : agentFilter(in: window) ?? ""
        lastFrontmost = NSWorkspace.shared.frontmostApplication?.processIdentifier ?? 0
        let focusOK = !requireFocus || lastFrontmost == pid
        let filterOK = filter == nil || lastFilter == filter
        if lastHeading == heading, focusOK, filterOK {
            matched = true
            break
        }
        RunLoop.current.run(until: Date().addingTimeInterval(0.1))
    } while Date() < deadline
    guard matched else {
        fail(
            "Expected route \(heading) filter=\(filter ?? "-") focus=\(requireFocus); "
                + "observed heading=\(lastHeading) filter=\(lastFilter) frontmost_pid=\(lastFrontmost)"
        )
    }
    writeJSON([
        "mode": "route",
        "pid": pid,
        "heading": heading,
        "agent_filter": filter ?? "",
        "frontmost": lastFrontmost == pid,
        "frontmost_pid": lastFrontmost,
    ])
    exit(0)
}

let reopen = args[1] == "reopen"
guard args.count == (reopen ? 7 : 8) else {
    fail("usage: launchservices-ax warm|reopen <pid> <executable> <bundle> [url] <heading> <agent|->")
}
let bundle = URL(fileURLWithPath: args[4])
let url = reopen ? "" : args[5]
let heading = args[args.count - 2]
let filter = expectedAgent(args.last)

// A normal Dock/Finder reopen has no URL and may never launch a second
// executable. Require the original minimized window and its existing route.
func focusedWindow() -> AXUIElement? {
    guard let raw = attribute(root, kAXFocusedWindowAttribute),
          CFGetTypeID(raw) == AXUIElementGetTypeID() else { return nil }
    return (raw as! AXUIElement)
}
var original: AXUIElement?
if reopen {
    guard NSWorkspace.shared.frontmostApplication?.processIdentifier == pid,
          let window = focusedWindow(),
          attribute(window, kAXMinimizedAttribute) as? Bool == false,
          pageHeading(in: window) == heading, filter == nil || agentFilter(in: window) == filter,
          AXUIElementSetAttributeValue(window, kAXMinimizedAttribute as CFString, kCFBooleanTrue) == .success,
          waitUntil(Date().addingTimeInterval(5), {
              attribute(window, kAXMinimizedAttribute) as? Bool == true
          }) else { fail("Could not minimize the focused window on the expected route") }
    original = window
}

let helper = NSApplication.shared
helper.setActivationPolicy(.accessory)
helper.finishLaunching()
let panel = NSWindow(
    contentRect: NSRect(x: 0, y: 0, width: 320, height: 60),
    styleMask: [.titled],
    backing: .buffered,
    defer: false
)
panel.title = "SAGE · LaunchServices focus probe"
panel.center()
panel.makeKeyAndOrderFront(nil)
helper.activate(ignoringOtherApps: true)
let focusDeadline = Date().addingTimeInterval(5)
guard waitUntil(focusDeadline, {
    while let event = helper.nextEvent(
        matching: .any,
        until: .distantPast,
        inMode: .default,
        dequeue: true
    ) {
        helper.sendEvent(event)
    }
    return helper.isActive
        && panel.isKeyWindow
        && NSWorkspace.shared.frontmostApplication?.processIdentifier == getpid()
}) else {
    fail("Could not establish a neutral focus owner before LaunchServices handoff")
}
if let original {
    RunLoop.current.run(until: Date().addingTimeInterval(0.6))
    guard attribute(original, kAXMinimizedAttribute) as? Bool == true, !app.isHidden else {
        fail("Expected the original window to remain minimized before reopen")
    }
}
guard NSWorkspace.shared.frontmostApplication?.processIdentifier == getpid(), panel.isKeyWindow else {
    fail("Lost the neutral focus owner before the warm launch")
}

let open = Process()
open.executableURL = URL(fileURLWithPath: "/usr/bin/open")
open.arguments = reopen ? ["-a", bundle.path] : ["-a", bundle.path, "-u", url]
let start = ProcessInfo.processInfo.systemUptime
do {
    try open.run()
} catch {
    fail("Could not invoke LaunchServices open: \(error)")
}
open.waitUntilExit()
guard open.terminationStatus == 0 else {
    fail("LaunchServices open exited with status \(open.terminationStatus)")
}

var focusedAt: Double?
var matchedAt: Double?
var lastHeading = ""
var lastFilter = ""
let deadline = Date().addingTimeInterval(15)
repeat {
    var active = NSWorkspace.shared.frontmostApplication?.processIdentifier == pid
    if active, let original {
        active = attribute(original, kAXMinimizedAttribute) as? Bool == false
            && focusedWindow().map { CFEqual(original, $0) } == true
    }
    let now = ProcessInfo.processInfo.systemUptime
    if active, focusedAt == nil {
        focusedAt = (now - start) * 1_000
    }
    let window = original ?? visibleWindow()
    lastHeading = pageHeading(in: window) ?? ""
    lastFilter = filter == nil ? "" : agentFilter(in: window) ?? ""
    let filterOK = filter == nil || lastFilter == filter
    if active, lastHeading == heading, filterOK {
        matchedAt = (now - start) * 1_000
        break
    }
    RunLoop.current.run(until: Date().addingTimeInterval(0.05))
} while Date() < deadline

guard let focusedAt, let matchedAt else {
    fail(
        "Warm LaunchServices link \(url) did not reach \(heading) filter=\(filter ?? "-"); "
            + "observed heading=\(lastHeading) filter=\(lastFilter)"
    )
}
writeJSON([
    "mode": args[1],
    "pid": pid,
    "url": url,
    "heading": heading,
    "agent_filter": filter ?? "",
    "frontmost": true,
    "focused_ms": focusedAt,
    "matched_ms": matchedAt,
])
panel.close()
exit(0)
