// Observe display-delivered frames for one disposable window without saving
// or transmitting pixels. Each frame is reduced to a small sampled
// fingerprint so unchanged capture frames can be ignored.
import AppKit
import CoreMedia
import CoreVideo
import Darwin
import Foundation
import ScreenCaptureKit

func fail(_ message: String, code: Int32 = 1) -> Never {
    FileHandle.standardError.write(Data((message + "\n").utf8))
    Darwin.exit(code)
}

guard CommandLine.arguments.count == 3,
      let pid = pid_t(CommandLine.arguments[1]), pid > 0,
      CommandLine.arguments[2].hasPrefix("/private/tmp/")
else {
    fail("usage: window-frames <pid> /private/tmp/<frames.jsonl>", code: 2)
}
let targetPID = pid
let outputPath = CommandLine.arguments[2]

func writeJSON(_ object: Any, to handle: FileHandle) {
    guard let data = try? JSONSerialization.data(withJSONObject: object, options: [.sortedKeys]),
          var line = String(data: data, encoding: .utf8)
    else { return }
    line += "\n"
    try? handle.write(contentsOf: Data(line.utf8))
}

func fingerprint(_ pixels: CVPixelBuffer) -> UInt64 {
    CVPixelBufferLockBaseAddress(pixels, .readOnly)
    defer { CVPixelBufferUnlockBaseAddress(pixels, .readOnly) }
    guard let base = CVPixelBufferGetBaseAddress(pixels) else { return 0 }
    let width = CVPixelBufferGetWidth(pixels)
    let height = CVPixelBufferGetHeight(pixels)
    let rowBytes = CVPixelBufferGetBytesPerRow(pixels)
    let bytes = base.assumingMemoryBound(to: UInt8.self)
    let rowStep = max(1, height / 255)
    let columnStep = max(1, (width * 4) / 257)
    var hash: UInt64 = 0xcbf29ce484222325
    var row = 0
    while row < height {
        let line = bytes.advanced(by: row * rowBytes)
        var column = 0
        while column < width * 4 {
            hash ^= UInt64(line[column])
            hash &*= 0x100000001b3
            column += columnStep
        }
        row += rowStep
    }
    return hash
}

final class FrameOutput: NSObject, SCStreamOutput {
    let file: FileHandle
    let queue = DispatchQueue(label: "sage.window-frames")
    let startedUptime = ProcessInfo.processInfo.systemUptime
    let startedWallMs = Date().timeIntervalSince1970 * 1000
    var previousFingerprint: UInt64?
    var total = 0
    var statuses: [String: Int] = [:]
    var changed = 0
    var width = 0
    var height = 0
    var firstWallMs: Double?
    var lastWallMs: Double?

    init(file: FileHandle) {
        self.file = file
    }

    func stream(_ stream: SCStream, didOutputSampleBuffer sampleBuffer: CMSampleBuffer,
                of outputType: SCStreamOutputType) {
        guard outputType == .screen else { return }
        total += 1
        let attachments = CMSampleBufferGetSampleAttachmentsArray(sampleBuffer, createIfNecessary: false)
            as? [[SCStreamFrameInfo: Any]]
        let rawStatus = attachments?.first?[.status] as? Int
        statuses[String(rawStatus ?? -1), default: 0] += 1
        guard let rawStatus,
              let status = SCFrameStatus(rawValue: rawStatus),
              status == .complete,
              let pixels = CMSampleBufferGetImageBuffer(sampleBuffer) else { return }
        let current = fingerprint(pixels)
        if current == previousFingerprint { return }
        previousFingerprint = current
        changed += 1
        let nowUptime = ProcessInfo.processInfo.systemUptime
        let ptsSeconds = CMTimeGetSeconds(CMSampleBufferGetOutputPresentationTimeStamp(sampleBuffer))
        let ptsValid = ptsSeconds.isFinite && abs(ptsSeconds - nowUptime) < 5
        let eventUptime = ptsValid ? ptsSeconds : nowUptime
        let wallMs = startedWallMs + (eventUptime - startedUptime) * 1000
        if firstWallMs == nil { firstWallMs = wallMs }
        lastWallMs = wallMs
        width = CVPixelBufferGetWidth(pixels)
        height = CVPixelBufferGetHeight(pixels)
        writeJSON([
            "event": "frame",
            "seq": changed,
            "wall_ms": wallMs,
            "pts_ms": ptsValid ? ptsSeconds * 1000 : NSNull(),
            "callback_wall_ms": startedWallMs + (nowUptime - startedUptime) * 1000,
            "clock_delta_ms": ptsValid ? (nowUptime - ptsSeconds) * 1000 : NSNull(),
            "width": width,
            "height": height,
            "fingerprint": String(format: "%016llx", current),
        ], to: file)
    }

    func finish() {
        writeJSON([
            "event": "summary",
            "started_wall_ms": startedWallMs,
            "started_uptime": startedUptime,
            "total_callbacks": total,
            "changed_frames": changed,
            "statuses": statuses,
            "width": width,
            "height": height,
            "first_wall_ms": firstWallMs.map { $0 as Any } ?? NSNull(),
            "last_wall_ms": lastWallMs.map { $0 as Any } ?? NSNull(),
        ], to: file)
        try? file.close()
    }
}

func findWindow() async throws -> SCWindow {
    let deadline = Date().addingTimeInterval(10)
    repeat {
        let content = try await SCShareableContent.excludingDesktopWindows(
            false, onScreenWindowsOnly: false)
        if let window = content.windows.first(where: {
            $0.owningApplication?.processID == targetPID && $0.isOnScreen
                && $0.title == "SAGE"
        }) {
            return window
        }
        try await Task.sleep(nanoseconds: 100_000_000)
    } while Date() < deadline
    throw NSError(domain: "window-frames", code: 2,
                  userInfo: [NSLocalizedDescriptionKey: "No visible window for pid \(targetPID)"])
}

let signalQueue = DispatchQueue(label: "sage.window-frames.signal")
var signalSources: [DispatchSourceSignal] = []
let stop = DispatchSemaphore(value: 0)
for sig in [SIGINT, SIGTERM] {
    signal(sig, SIG_IGN)
    let source = DispatchSource.makeSignalSource(signal: sig, queue: signalQueue)
    source.setEventHandler { stop.signal() }
    source.resume()
    signalSources.append(source)
}

func run() async throws {
    let window = try await findWindow()
    let scale = NSScreen.main?.backingScaleFactor ?? 2
    let width = max(2, Int(window.frame.width * scale))
    let height = max(2, Int(window.frame.height * scale))
    FileManager.default.createFile(atPath: outputPath, contents: nil)
    guard let file = FileHandle(forWritingAtPath: outputPath) else {
        throw NSError(domain: "window-frames", code: 3,
                      userInfo: [NSLocalizedDescriptionKey: "Cannot open output file"])
    }
    let output = FrameOutput(file: file)
    writeJSON([
        "event": "header",
        "pid": targetPID,
        "window_id": window.windowID,
        "title": window.title ?? "",
        "width": width,
        "height": height,
        "scale": scale,
        "started_wall_ms": output.startedWallMs,
        "started_uptime": output.startedUptime,
    ], to: file)

    let configuration = SCStreamConfiguration()
    configuration.width = width
    configuration.height = height
    configuration.minimumFrameInterval = CMTime(value: 1, timescale: 120)
    configuration.queueDepth = 8
    configuration.pixelFormat = kCVPixelFormatType_32BGRA
    configuration.showsCursor = false
    configuration.capturesAudio = false
    let filter = SCContentFilter(desktopIndependentWindow: window)
    let stream = SCStream(filter: filter, configuration: configuration, delegate: nil)
    try stream.addStreamOutput(output, type: .screen, sampleHandlerQueue: output.queue)
    try await stream.startCapture()
    writeJSON([
        "event": "ready",
        "pid": targetPID,
        "window_id": window.windowID,
        "title": window.title ?? "",
        "width": width,
        "height": height,
        "scale": scale,
    ], to: FileHandle.standardOutput)
    await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
        DispatchQueue.global().async {
            stop.wait()
            continuation.resume()
        }
    }
    try await stream.stopCapture()
    output.queue.sync { output.finish() }
}

Task {
    do {
        try await run()
        Darwin.exit(0)
    } catch {
        fail("window-frames failed: \(error.localizedDescription)")
    }
}
dispatchMain()
