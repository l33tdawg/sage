// Run only from the disposable installed-app harness. Do not request access,
// send global keystrokes or inspect any window outside the launched process.
import AppKit
import ApplicationServices

func fail(_ message: String) -> Never {
    FileHandle.standardError.write(Data((message + "\n").utf8))
    exit(1)
}

let args = CommandLine.arguments
guard args.count == 4, ["install", "reinstall", "focus"].contains(args[3]), let pid = pid_t(args[1]), pid > 0,
      args[2].contains("/sage-native-shell-macos-runtime."),
      args[2].hasSuffix(".app/Contents/MacOS/sage-shell")
else { fail("Expected the temporary installed shell process") }
let expected = URL(fileURLWithPath: args[2]).resolvingSymlinksInPath()
let registration = Date().addingTimeInterval(5)
while NSRunningApplication(processIdentifier: pid)?.executableURL == nil && Date() < registration {
    RunLoop.current.run(until: Date().addingTimeInterval(0.1))
}
guard let app = NSRunningApplication(processIdentifier: pid),
      app.executableURL?.resolvingSymlinksInPath().path == expected.path
else { fail("Could not confirm the temporary app executable") }
guard AXIsProcessTrusted() else { fail("Accessibility inspection unavailable") }
_ = app.activate(options: [])
let root = AXUIElementCreateApplication(pid)
AXUIElementSetMessagingTimeout(root, 2)
// Ask only this disposable app to expose its full WebKit accessibility tree.
if args[3] != "focus" { AXUIElementSetAttributeValue(root, "AXEnhancedUserInterface" as CFString, kCFBooleanTrue) }

func attribute(_ element: AXUIElement, _ key: String) -> AnyObject? {
    var result: CFTypeRef?
    guard AXUIElementCopyAttributeValue(element, key as CFString, &result) == .success else { return nil }
    return result
}

if args[3] == "focus" {
    let rootPath = NSString.path(withComponents: Array(expected.pathComponents.dropLast(5)))
    guard let supplied = ProcessInfo.processInfo.environment["SAGE_HOME"],
          URL(fileURLWithPath: supplied).resolvingSymlinksInPath().path == rootPath + "/home",
          FileManager.default.fileExists(atPath: rootPath + "/home/preserve.sentinel")
    else { fail("Expected isolated home under \(rootPath)") }
    func now() -> Double { ProcessInfo.processInfo.systemUptime }
    func observe(_ condition: () -> Bool) -> Bool {
        let deadline = now() + 5
        repeat {
            if condition() { return true }
            RunLoop.current.run(until: Date().addingTimeInterval(0.01))
        } while now() < deadline
        return false
    }
    func focusedWindow() -> AXUIElement? {
        guard NSWorkspace.shared.frontmostApplication?.processIdentifier == pid,
              let window = attribute(root, kAXFocusedWindowAttribute),
              CFGetTypeID(window) == AXUIElementGetTypeID() else { return nil }
        return (window as! AXUIElement)
    }
    guard observe({ focusedWindow() != nil }), let window = focusedWindow() else { fail("No initial focus") }
    func minimized() -> Bool? { attribute(window, kAXMinimizedAttribute) as? Bool }
    // Keep the foreground app identical across both cases. Never activate a
    // user's other apps or read their windows.
    let helper = NSApplication.shared
    helper.setActivationPolicy(.accessory)
    helper.finishLaunching()
    let panel = NSWindow(contentRect: NSRect(x: 0, y: 0, width: 320, height: 60),
                         styleMask: [.titled], backing: .buffered, defer: false)
    panel.title = "SAGE · Measuring window focus"
    panel.center()
    struct Batch {
        var samples = [Double]()
        var exits = [Double]()
        var restores = [Double]()
        var p95: Double { samples.sorted()[18] }
        var report: [String: Any] {
            var result: [String: Any] = [
                "samples_ms": samples, "exit_ms": exits,
                "p50_ms": samples.sorted()[9], "p95_ms": p95
            ]
            if !restores.isEmpty { result["unminimized_ms"] = restores }
            return result
        }
    }
    var background = Batch()
    var dock = Batch()
    func prepare(minimize: Bool) {
        if minimize {
            guard AXUIElementSetAttributeValue(window, kAXMinimizedAttribute as CFString, kCFBooleanTrue) == .success,
                  observe({ minimized() == true }) else { fail("Could not minimize original window") }
        }
        panel.makeKeyAndOrderFront(nil)
        helper.activate(ignoringOtherApps: true)
        guard observe({
            while let event = helper.nextEvent(matching: .any, until: .distantPast,
                                               inMode: .default, dequeue: true) {
                helper.sendEvent(event)
            }
            return helper.isActive && panel.isKeyWindow
        }) else { fail("No test window focus: active=\(helper.isActive), key=\(panel.isKeyWindow)") }
        RunLoop.current.run(until: Date().addingTimeInterval(0.6))
        guard NSWorkspace.shared.frontmostApplication?.processIdentifier == getpid(),
              panel.isKeyWindow, !app.isHidden, minimized() == minimize
        else { fail("Unexpected initial window state") }
    }
    func measure(_ batch: inout Batch, minimize: Bool) throws {
        prepare(minimize: minimize)
        let launch = Process()
        launch.executableURL = expected
        launch.standardOutput = FileHandle.nullDevice
        launch.standardError = FileHandle.nullDevice
        let start = now()
        try launch.run()
        var exited: Double?
        var restored: Double?
        var focused: Double?
        let complete = observe {
            if exited == nil, !launch.isRunning { exited = (now() - start) * 1000 }
            if focused == nil, minimized() == false {
                if restored == nil { restored = (now() - start) * 1000 }
                if let active = focusedWindow(), CFEqual(active, window) {
                    focused = (now() - start) * 1000
                }
            }
            return exited != nil && focused != nil
        }
        guard complete, let elapsed = focused, let exitTime = exited, let restoreTime = restored,
              launch.terminationStatus == 0 else {
            if launch.isRunning { launch.terminate() }
            fail("Warm launch failed to exit or restore existing window")
        }
        batch.exits.append(exitTime)
        if minimize { batch.restores.append(restoreTime) }
        batch.samples.append(elapsed)
    }
    for i in 0..<20 {
        if i.isMultiple(of: 2) { try measure(&background, minimize: false) }
        try measure(&dock, minimize: true)
        if !i.isMultiple(of: 2) { try measure(&background, minimize: false) }
    }
    // Diagnostic only: restoration through AX bypasses the single-instance
    // launch path. It cannot substitute for a successful app relaunch.
    var direct = [Double]()
    for _ in 0..<20 {
        prepare(minimize: true)
        let start = now()
        guard AXUIElementSetAttributeValue(window, kAXMinimizedAttribute as CFString, kCFBooleanFalse) == .success,
              observe({ minimized() == false }) else { fail("Direct restoration failed") }
        direct.append((now() - start) * 1000)
        _ = app.activate(options: [])
        guard observe({
            guard let active = focusedWindow() else { return false }
            return CFEqual(active, window)
        }) else { fail("Original window unavailable after direct restore") }
    }
    let report: [String: Any] = [
        "background": background.report, "minimized": dock.report, "direct_restore_ms": direct
    ]
    FileHandle.standardOutput.write(try JSONSerialization.data(withJSONObject: report))
    if max(background.p95, dock.p95) > 500 { fail("Warm focus exceeds 500 ms p95") }
    exit(0)
}

var roles = Set<String>()
var observations = Set<String>()
func find(_ names: [String]) -> (String, AXUIElement)? {
    var matches = [String: AXUIElement]()
    var visited = 0
    func visit(_ item: AXUIElement, depth: Int) {
        guard depth < 45, visited < 1500 else { return }
        visited += 1
        let role = attribute(item, kAXRoleAttribute) as? String ?? "unknown"
        roles.insert(role)
        if role == kAXMenuBarRole { return }
        if [kAXButtonRole, "AXToggle", kAXCheckBoxRole, kAXDisclosureTriangleRole,
            "AXSummary", kAXPopUpButtonRole, kAXMenuItemRole].contains(role) {
            for key in [kAXTitleAttribute, kAXDescriptionAttribute] {
                guard let text = attribute(item, key) as? String else { continue }
                let name = text.trimmingCharacters(in: .whitespacesAndNewlines)
                if ["Unlock", "Live activity", "Activity offline", "Pause display", "Resume display"].contains(name) {
                    let expanded = attribute(item, kAXExpandedAttribute) as? Bool
                    let enabled = attribute(item, kAXEnabledAttribute) as? Bool
                    observations.insert("\(name) \(role) expanded=\(String(describing: expanded)) enabled=\(String(describing: enabled))")
                }
                if names.contains(name), attribute(item, kAXEnabledAttribute) as? Bool != false {
                    matches[name] = item
                }
            }
        }
        var children: CFArray?
        if AXUIElementCopyAttributeValues(item, kAXChildrenAttribute as CFString, 0, 1500, &children) == .success,
           let elements = children as? [AXUIElement] {
            for child in elements { visit(child, depth: depth + 1) }
        }
    }
    // A WebKit modal can become the focused subtree before the window's
    // child list catches up. Walk the focused control and its nearby group.
    if let focused = attribute(root, kAXFocusedUIElementAttribute),
       CFGetTypeID(focused) == AXUIElementGetTypeID() {
        let element = focused as! AXUIElement
        visit(element, depth: 0)
        if let parent = attribute(element, kAXParentAttribute),
           CFGetTypeID(parent) == AXUIElementGetTypeID() {
            visit(parent as! AXUIElement, depth: 0)
        }
    }
    if let windows = attribute(root, kAXWindowsAttribute) as? [AXUIElement] {
        for window in windows {
            if !app.isActive { AXUIElementPerformAction(window, kAXRaiseAction as CFString) }
            visit(window, depth: 0)
        }
    }
    if let focused = attribute(root, kAXFocusedWindowAttribute), CFGetTypeID(focused) == AXUIElementGetTypeID() {
        visit(focused as! AXUIElement, depth: 0)
    }
    for name in names {
        if let match = matches[name] { return (name, match) }
    }
    return nil
}

func checkEnabled(_ name: String, pressed: Bool? = nil) {
    let deadline = Date().addingTimeInterval(10)
    while !app.isTerminated && Date() < deadline {
        if let (_, element) = find([name]),
           attribute(element, kAXEnabledAttribute) as? Bool == true,
           pressed == nil || attribute(element, kAXValueAttribute) as? Bool == pressed {
            print("Verified enabled: " + name + (pressed == true ? " (pressed)" : ""))
            return
        }
        RunLoop.current.run(until: Date().addingTimeInterval(0.2))
    }
    print("Observed control states:", observations.sorted())
    fail("Expected an enabled installed app control: " + name)
}

func checkColors(_ expected: String) {
    let deadline = Date().addingTimeInterval(10)
    while !app.isTerminated && Date() < deadline {
        if let (_, control) = find(["Memory colors"]),
           attribute(control, kAXValueAttribute) as? String == expected {
            print("Verified memory colors: " + expected)
            return
        }
        RunLoop.current.run(until: Date().addingTimeInterval(0.2))
    }
    fail("Expected memory colors: " + expected)
}

func press(_ name: String, dismissWelcome: Bool = false) {
    let deadline = Date().addingTimeInterval(16)
    let names = dismissWelcome ? ["Close setup", "Close guide", name] : [name]
    while !app.isTerminated && Date() < deadline {
        if let (label, element) = find(names),
           AXUIElementPerformAction(element, kAXPressAction as CFString) == .success {
            print("Installed app: " + label)
            if label == name { return }
        }
        RunLoop.current.run(until: Date().addingTimeInterval(0.25))
    }
    print("Test shell active:", app.isActive, "launched:", app.isFinishedLaunching, "hidden:", app.isHidden)
    print("Windows:", (attribute(root, "AXWindows") as? [AXUIElement])?.count ?? -1)
    print("Observed roles:", roles.sorted(), "Activity states:", observations.sorted())
    fail("Could not operate installed app control: " + name)
}

func unlockFixture(_ value: String) {
    let deadline = Date().addingTimeInterval(15)
    while !app.isTerminated && Date() < deadline {
        if let focused = attribute(root, kAXFocusedUIElementAttribute),
           CFGetTypeID(focused) == AXUIElementGetTypeID() {
            let field = focused as! AXUIElement
            if attribute(field, kAXSubroleAttribute) as? String == kAXSecureTextFieldSubrole {
                guard find(["Try v12", "Quick tour", "Task board", "Open board card", "Back to ownership"]) == nil else {
                    fail("Dashboard controls still visible while locked")
                }
                // WebKit accepts AXValue writes without firing the form's input
                // event. Deliver text only to this verified shell's secure field.
                let keys = Dictionary(uniqueKeysWithValues: zip("0123456789abcdef".utf16,
                    [CGKeyCode](arrayLiteral: 29, 18, 19, 20, 21, 23, 22, 26, 28, 25, 0, 11, 8, 2, 14, 3)))
                for unit in value.utf16 {
                    guard let key = keys[unit], !app.isTerminated, app.isActive,
                          let current = attribute(root, kAXFocusedUIElementAttribute),
                          CFEqual(field, current),
                          let down = CGEvent(keyboardEventSource: nil, virtualKey: key, keyDown: true),
                          let up = CGEvent(keyboardEventSource: nil, virtualKey: key, keyDown: false)
                    else { fail("Lost the disposable secure field") }
                    var character = unit
                    down.keyboardSetUnicodeString(stringLength: 1, unicodeString: &character)
                    down.postToPid(pid)
                    up.postToPid(pid)
                    RunLoop.current.run(until: Date().addingTimeInterval(0.025))
                }
                press("Unlock")
                checkEnabled("Lock CEREBRUM")
                return
            }
        }
        RunLoop.current.run(until: Date().addingTimeInterval(0.2))
    }
    fail("Expected focused secure field in installed app")
}

if args[3] == "reinstall", ProcessInfo.processInfo.environment["SAGE_CHECK_EXPLORER_LOCK"] == "1" {
    guard let fixture = readLine(), fixture.range(of: "^[0-9a-f]{64}$", options: .regularExpression) != nil
    else { fail("Missing disposable fixture") }
    unlockFixture(fixture)
    press("Try v12", dismissWelcome: true)
    press("Task board")
    press("View ownership")
    checkEnabled("Open board card")
    press("Lock CEREBRUM")
    unlockFixture(fixture)
} else {
    press("Try v12", dismissWelcome: true)
}
checkEnabled("Quick tour")
if args[3] == "reinstall" {
    checkEnabled("Switch to dark theme")
    checkEnabled("Large text", pressed: true)
    checkEnabled("2D links", pressed: true)
    press("Map options ▾")
    checkColors("By domain")
    print("Verified installed display preferences after reinstall")
    press("Reset display")
    checkEnabled("3D brain", pressed: true)
    checkColors("Single color")
    checkEnabled("Large text", pressed: true)
    checkEnabled("Switch to dark theme")
    press("Map options ▴")
    // Only the browser journey seeds a task in the disposable profile.
    if ProcessInfo.processInfo.environment["SAGE_CHECK_EXPLORER_BROWSER"] == "1" {
        press("Task board")
        press("View ownership")
        press("Open board card")
        press("Back to ownership")
        checkEnabled("Open board card")
    }
    exit(0)
}
press("Live activity", dismissWelcome: true)
press("Pause display")
checkEnabled("Live activity · Display paused")
press("Resume display")
checkEnabled("Pause display")
press("Live activity")
press("Quick tour")
checkEnabled("End tour")
press("Next")
// Back is disabled on the first step.
checkEnabled("Back")
press("End tour")
press("2D links")
checkEnabled("2D links", pressed: true)
press("Map options ▾")
checkColors("Single color")
press("Memory colors")
press("By domain")
checkColors("By domain")
press("Map options ▴")
press("Large text")
checkEnabled("Large text", pressed: true)
press("Switch to light theme")
checkEnabled("Switch to dark theme")
press("Home")
checkEnabled("Try v12")
