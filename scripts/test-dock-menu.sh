#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d "${TMPDIR:-/tmp}/sage-dock.XXXXXXXX")
trap 'rm -rf "$work"' EXIT

# Compile the actual delegate with a test entry point in the same Swift file.
# Never invoke applicationDidFinishLaunching, browser automation or a SAGE node.
sed '/^let app = NSApplication.shared$/,$d' cmd/sage-tray/main.swift > "$work/main.swift"
cat >> "$work/main.swift" <<'SWIFT'
extension SAGEApp {
    func exerciseMenu() throws {
        func menu() -> NSMenu {
            let result = applicationDockMenu(NSApp)!
            result.update()
            return result
        }
        func checkStatus(_ title: String, open: Bool = false) {
            let m = menu()
            precondition(m.item(withTitle: title)?.isEnabled == false, title)
            precondition(m.item(withTitle: "Open CEREBRUM")?.isEnabled == open)
            for action in ["Start SAGE", "Stop SAGE", "Restart SAGE"] {
                precondition(m.item(withTitle: action) == nil)
            }
        }
        let stopped = menu()
        precondition(stopped.item(withTitle: "Start SAGE")?.isEnabled == true)
        precondition(stopped.item(withTitle: "Open CEREBRUM")?.isEnabled == false)
        checkingForServer = true
        checkStatus("Checking for SAGE…")
        checkingForServer = false
        awaitingExternalServer = true
        checkStatus("Checking for SAGE…")
        awaitingExternalServer = false
        adoptedExternalServer = true
        checkStatus("SAGE is running outside this app", open: true)
        precondition(menu().item(withTitle: "Quit Dock App Only")?.isEnabled == true)
        adoptedExternalServer = false
        recoveringInstanceLock = true
        checkStatus("Restarting SAGE…")
        recoveringInstanceLock = false

        func child() throws -> Process {
            let p = Process()
            p.executableURL = URL(fileURLWithPath: "/bin/sleep")
            p.arguments = ["15"]
            try p.run()
            serverProcess = p
            return p
        }
        let first = try child()
        let old = menu()
        precondition(old.item(withTitle: "Stop SAGE")?.toolTip != nil)
        old.performActionForItem(at: old.indexOfItem(withTitle: "Stop SAGE"))
        checkStatus("Stopping SAGE…")
        // A delayed watchdog callback must not change Stop into Restart.
        recoverUnresponsiveServer(first)
        first.waitUntilExit()
        serverDidExit(first)
        precondition(pendingServerRestart == nil && dockState == .stopped)
        old.performActionForItem(at: old.indexOfItem(withTitle: "Restart SAGE"))
        precondition(dockState == .stopped)

        let second = try child()
        old.performActionForItem(at: old.indexOfItem(withTitle: "Stop SAGE"))
        precondition(second.isRunning && dockState == .running)
        let current = menu()
        current.performActionForItem(at: current.indexOfItem(withTitle: "Restart SAGE"))
        checkStatus("Restarting SAGE…")
        second.waitUntilExit()
        serverDidExit(second)
        checkStatus("Restarting SAGE…")
        pendingServerRestart?.cancel()
        serverLogQueue.sync {}
    }
}
let app = NSApplication.shared
app.setActivationPolicy(.prohibited)
try SAGEApp().exerciseMenu()
print("Dock controls passed: ownership, transitions, stale actions, stop and restart")
SWIFT
swiftc -framework Cocoa "$work/main.swift" -o "$work/check"
SAGE_HOME="$work" "$work/check"
