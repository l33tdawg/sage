// Passive observer for a disposable installed shell. The parent owns launch,
// loss and cleanup. AX availability across a display refresh is not
// proof of compositor presentation. Never prompt, activate or move focus.
import AppKit
import ApplicationServices
import QuartzCore

func fail(_ message: String) -> Never {
    FileHandle.standardError.write(Data((message + "\n").utf8))
    exit(1)
}

func emit(_ token: String) {
    FileHandle.standardOutput.write(Data((token + "\n").utf8))
}

func attribute(_ item: AXUIElement, _ key: String) -> AnyObject? {
    var value: CFTypeRef?
    guard AXUIElementCopyAttributeValue(item, key as CFString, &value) == .success else { return nil }
    return value
}

func element(_ item: AXUIElement, _ key: String) -> AXUIElement? {
    guard let raw = attribute(item, key), CFGetTypeID(raw) == AXUIElementGetTypeID() else { return nil }
    return (raw as! AXUIElement)
}

func bounds(_ item: AXUIElement) -> CGRect? {
    var origin = CGPoint.zero
    var size = CGSize.zero
    guard let position = attribute(item, kAXPositionAttribute), CFGetTypeID(position) == AXValueGetTypeID(),
          AXValueGetValue(position as! AXValue, .cgPoint, &origin),
          let dimensions = attribute(item, kAXSizeAttribute), CFGetTypeID(dimensions) == AXValueGetTypeID(),
          AXValueGetValue(dimensions as! AXValue, .cgSize, &size),
          size.width > 0, size.height > 0 else { return nil }
    return CGRect(origin: origin, size: size)
}

// WebKit can hit the static text inside the heading or summary.
func contains(_ item: AXUIElement, _ child: AXUIElement?) -> Bool {
    var current = child
    for _ in 0..<6 {
        guard let node = current else { break }
        if CFEqual(node, item) { return true }
        current = element(node, kAXParentAttribute)
    }
    return false
}

func named(_ item: AXUIElement, _ names: Set<String>) -> Bool {
    for key in [kAXTitleAttribute, kAXDescriptionAttribute, kAXValueAttribute] {
        if let label = attribute(item, key) as? String, names.contains(label) { return true }
    }
    // Some WebKit roles expose their name only in a static text child.
    guard let children = attribute(item, kAXChildrenAttribute) as? [AXUIElement] else { return false }
    return children.contains { child in
        guard attribute(child, kAXRoleAttribute) as? String == kAXStaticTextRole,
              let value = attribute(child, kAXValueAttribute) as? String else { return false }
        return names.contains(value)
    }
}

func hit(_ item: AXUIElement, in window: CGRect, root: AXUIElement) -> CGPoint? {
    guard let frame = bounds(item) else { return nil }
    let center = CGPoint(x: frame.midX, y: frame.midY)
    var result: AXUIElement?
    guard window.contains(center),
          AXUIElementCopyElementAtPosition(root, Float(center.x), Float(center.y), &result) == .success,
          contains(item, result) else { return nil }
    return center
}

enum State: String {
    case starting, dashboard, retrying

    var heading: String? {
        switch self {
        case .starting: return "Connecting to SAGE"
        case .retrying: return "SAGE stopped unexpectedly"
        case .dashboard: return nil
        }
    }

    var actions: Set<String> {
        switch self {
        case .starting: return ["Still waiting? Find help on this computer"]
        case .retrying: return ["How many times will SAGE try?"]
        case .dashboard:
            return ["Close setup", "Close guide", "Memory explorer", "Menu", "Quick tour", "Settings - node configuration"]
        }
    }
}

struct Observation {
    let window: AXUIElement
    let screen: NSScreen
}

func sample(_ state: State, root: AXUIElement, app: NSRunningApplication) -> Observation? {
    guard app.isActive, !app.isHidden,
          let window = element(root, kAXFocusedWindowAttribute),
          attribute(window, kAXMinimizedAttribute) as? Bool == false,
          let frame = bounds(window) else { return nil }
    let names = state.actions
    let focused = element(root, kAXFocusedUIElementAttribute)
    if state != .dashboard, let focused,
       attribute(focused, kAXRoleAttribute) as? String == kAXButtonRole {
        // The previous dashboard still has focus. Do not walk its whole
        // WebKit tree while waiting for a recovery heading.
        return nil
    }
    var titlePoint: CGPoint?
    var actionPoint: CGPoint?
    var remaining = 256
    func visit(_ item: AXUIElement, depth: Int) {
        guard depth < 32, remaining > 0,
              actionPoint == nil || (state != .dashboard && titlePoint == nil) else { return }
        remaining -= 1
        let role = attribute(item, kAXRoleAttribute) as? String
        let disclosure = role == "AXSummary" || role == kAXDisclosureTriangleRole
        if role == kAXHeadingRole, let heading = state.heading, named(item, [heading]),
           contains(item, focused) ||
             attribute(item, kAXFocusedAttribute) as? Bool == true {
            titlePoint = hit(item, in: frame, root: root)
        } else if role == kAXButtonRole || (state != .dashboard && disclosure),
                  named(item, names), attribute(item, kAXEnabledAttribute) as? Bool == true {
            actionPoint = hit(item, in: frame, root: root)
        }
        if let children = attribute(item, kAXChildrenAttribute) as? [AXUIElement] {
            for child in children { visit(child, depth: depth + 1) }
        }
    }
    // A focused WebKit dialog can appear before the window tree catches up.
    if state == .dashboard, let focused,
       attribute(focused, kAXRoleAttribute) as? String == kAXButtonRole {
        visit(focused, depth: 0)
    }
    visit(window, depth: 0)
    guard let actionPoint, state == .dashboard || titlePoint != nil else { return nil }
    // AX and CG use top-left global display coordinates, unlike NSScreen.frame.
    for screen in NSScreen.screens {
        guard let number = screen.deviceDescription[NSDeviceDescriptionKey("NSScreenNumber")] as? NSNumber else { continue }
        let display = CGDisplayBounds(number.uint32Value)
        if display.contains(titlePoint ?? actionPoint), display.contains(actionPoint) {
            return Observation(window: window, screen: screen)
        }
    }
    return nil
}

final class Refresh: NSObject {
    let start = CACurrentMediaTime()
    var observed = false
    @objc func tick(_ link: CADisplayLink) { observed = link.timestamp > start }
}

@discardableResult
func observe(_ state: State, pid: pid_t, expected: URL, owner: NSRunningApplication? = nil,
             timestamp: Bool = false) -> NSRunningApplication {
    // Bound even a stalled synchronous AX call. This deadline runs only after
    // the corresponding command; waiting for loss is outside both samples.
    let watchdog = DispatchWorkItem { fail("Missing " + state.rawValue + " accessibility evidence") }
    DispatchQueue.global().asyncAfter(deadline: .now() + (state == .dashboard ? 45 : 8), execute: watchdog)
    defer { watchdog.cancel() }
    // The parent can send watch before AppKit has registered the process.
    // Retain this exact NSRunningApplication over both dashboard transitions.
    var candidate = owner ?? NSRunningApplication(processIdentifier: pid)
    while candidate?.executableURL == nil {
        RunLoop.current.run(until: Date().addingTimeInterval(0.01))
        candidate = owner ?? NSRunningApplication(processIdentifier: pid)
    }
    guard let app = candidate, app.processIdentifier == pid, !app.isTerminated,
          app.executableURL?.resolvingSymlinksInPath().path == expected.path else {
        fail("Unexpected shell process")
    }
    let root = AXUIElementCreateApplication(pid)
    AXUIElementSetMessagingTimeout(root, 0.2)
    // As in the installed Explorer check, enable the WebKit tree for this
    // verified disposable process only. Never request system permissions.
    if owner == nil {
        AXUIElementSetAttributeValue(root, "AXEnhancedUserInterface" as CFString, kCFBooleanTrue)
    }
    while !app.isTerminated {
        if let first = sample(state, root: root, app: app) {
            let refresh = Refresh()
            let link = first.screen.displayLink(target: refresh, selector: #selector(Refresh.tick(_:)))
            link.add(to: .current, forMode: .default)
            while !refresh.observed {
                RunLoop.current.run(mode: .default, before: Date().addingTimeInterval(0.05))
            }
            link.invalidate()
            if let second = sample(state, root: root, app: app),
               CFEqual(first.window, second.window), first.screen == second.screen, !app.isTerminated {
                emit(timestamp ? "\(state.rawValue) \(DispatchTime.now().uptimeNanoseconds)" : state.rawValue)
                return app
            }
        }
        RunLoop.current.run(until: Date().addingTimeInterval(0.01))
    }
    fail("Shell exited before observation")
}

let args = CommandLine.arguments
let firstInstall = args.count == 3 && args[2] == "--first-install"
guard args.count == 2 || firstInstall, args[1].hasPrefix("/") else { fail("Expected an absolute shell path") }
let expected = URL(fileURLWithPath: args[1]).resolvingSymlinksInPath()
guard expected.path.range(of: #"/sage-native-shell-macos-runtime\.[^/]+/Applications/[^/]+\.app/Contents/MacOS/sage-shell$"#,
                          options: .regularExpression) != nil,
      FileManager.default.isExecutableFile(atPath: expected.path) else { fail("Expected a temporary installed shell") }
guard AXIsProcessTrusted() else { fail("Accessibility inspection unavailable") }
// First install stays owned by the lifecycle harness. Start before releasing
// its launch barrier; the interval includes the pipe handoff and spawn.
if firstInstall {
    emit("ready \(DispatchTime.now().uptimeNanoseconds)")
} else {
    emit("ready")
}
guard let command = readLine(), command.hasPrefix("watch "),
      let pid = pid_t(command.dropFirst(6)), pid > 0, command == "watch \(pid)" else { fail("Expected watch command") }
let owner = observe(.starting, pid: pid, expected: expected, timestamp: firstInstall)
if firstInstall { exit(0) }
for (command, state) in [("dashboard", State.dashboard), ("loss", .retrying), ("dashboard", .dashboard)] {
    guard readLine() == command else { fail("Unexpected recovery command") }
    observe(state, pid: pid, expected: expected, owner: owner)
}
