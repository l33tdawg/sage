// Only run against the instrumented, disposable macOS build.
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { observeReady } from "./atlas-startup.mjs";

const scenario = process.argv[3] || "automatic";
const dockFirst = scenario === "dock-first";
const shellFirst = scenario === "shell-first";
if (
  !dockFirst &&
  !shellFirst &&
  !["automatic", "stop", "exhaust", "handoff", "coordinated"].includes(scenario)
)
  throw Error("Unknown recovery scenario");
const contents = resolve(process.argv[2] || "", "Contents");
const daemon = contents + "/Resources/binaries/sage-gui";
if (
  process.platform !== "darwin" ||
  execFileSync(
    "plutil",
    ["-extract", "CFBundleIdentifier", "raw", contents + "/Info.plist"],
    { encoding: "utf8" },
  ).trim() !== "com.sage.recovery.profile"
)
  throw Error("Expected the dedicated recovery profile build");
const home = await mkdtemp("/private/tmp/sage-loss-");
const sockets = [],
  groups = [];
const controller = new AbortController();
const stopped = Promise.withResolvers();
const cancel = () => stopped.reject(Error("Interrupted"));
let last = "launch",
  timer;
const quitting = new Set();
function launch(path, args, env, stdin = "ignore") {
  const child = spawn(path, args, {
    env,
    detached: true,
    stdio: [stdin, "pipe", "ignore"],
  });
  groups.push(child);
  child.once("error", stopped.reject);
  child.once("exit", (code) => {
    if (!quitting.has(child) || code !== 0)
      stopped.reject(Error("Unexpected exit after " + last));
  });
  return child;
}
async function stop(child) {
  for (const signal of ["SIGTERM", "SIGKILL"]) {
    try {
      process.kill(-child.pid, signal);
      for (let i = 0; i < 50; i++) {
        await delay(100);
        process.kill(-child.pid, 0);
      }
    } catch (e) {
      if (e.code === "ESRCH") return;
      throw e;
    }
  }
  throw Error("Profiling process group still running");
}
try {
  for (let i = 0; i < 4; i++) {
    const socket = createServer();
    sockets.push(socket);
    socket.listen(0, "127.0.0.1");
    await once(socket, "listening");
  }
  const [rest, rpc, p2p, tls] = sockets.map(
    (s) => "127.0.0.1:" + s.address().port,
  );
  const env = {
    SAGE_HOME: home,
    SAGE_RECOVERY_TEST: scenario,
    SAGE_NO_BROWSER: "1",
    REST_ADDR: rest,
    SAGE_TLS_ADDR: tls,
    SAGE_CMT_RPC_ADDR: "tcp://" + rpc,
    SAGE_CMT_P2P_ADDR: "tcp://" + p2p,
  };
  sockets.forEach((s) => s.close());
  const ready = (since) =>
    observeReady(home, "http://" + rest, since, controller.signal);
  const dockPath = home + "/profile-dock";
  if (dockFirst || shellFirst) {
    const [tray, driver] = await Promise.all([
      readFile(new URL("../../cmd/sage-tray/main.swift", import.meta.url), "utf8"),
      readFile(new URL("./recovery-dock.swift", import.meta.url), "utf8"),
    ]);
    const parts = tray.split("let app = NSApplication.shared");
    if (parts.length !== 2 || !parts[0].includes("127.0.0.1:8080/health"))
      throw Error("Unexpected Dock entry point");
    await writeFile(
      home + "/main.swift",
      parts[0].replaceAll("127.0.0.1:8080", rest) + driver,
    );
    execFileSync("swiftc", [
      "-framework", "Cocoa", home + "/main.swift", "-o", dockPath,
    ]);
  }
  let dock, menuLines;
  const select = async (action, expected) => {
    const result = once(menuLines, "line");
    dock.stdin.write(action + "\n");
    const [line] = await Promise.race([result, stopped.promise]);
    if (line !== "MENU:" + expected) throw Error("Unexpected Dock response");
  };
  const openDock = async () => {
    dock = launch(dockPath, [daemon, scenario], env, "pipe");
    dock.stdin.on("error", stopped.reject);
    menuLines = createInterface({ input: dock.stdout });
    await select("Start SAGE", dockFirst ? "Stop SAGE" : "Quit Dock App Only");
  };
  const measurements = {};
  const signals = new Map(
    [
      "explorer",
      "unavailable",
      "restored",
      "retrying",
      "exhausted",
      "settings",
    ].map((name) => [name, Promise.withResolvers()]),
  );
  process.once("SIGINT", cancel);
  process.once("SIGTERM", cancel);
  timer = setTimeout(
    () => stopped.reject(Error("Timed out after " + last)),
    50000,
  );
  if (dockFirst) {
    await openDock();
    await Promise.race([ready(performance.now()), stopped.promise]);
  }
  const start = performance.now();
  const shell = launch(contents + "/MacOS/sage-shell", [], env);
  createInterface({ input: shell.stdout }).on("line", (line) => {
    if (!line.startsWith("PROFILE:")) return;
    last = line.slice(8);
    if (scenario === "coordinated" || dockFirst || shellFirst)
      console.error("Window:", last);
    if (last.startsWith("failed ")) stopped.reject(Error(last));
    const time = performance.now();
    if (
      last === "starting" &&
      !measurements.explorerMs &&
      measurements.startingMs === undefined
    )
      measurements.startingMs = Math.ceil(time - start);
    signals.get(last)?.resolve(time);
  });
  const wait = (name) =>
    Promise.race([signals.get(name).promise, stopped.promise]);
  const initial = await Promise.race([ready(start), stopped.promise]);
  measurements.explorerMs = Math.ceil((await wait("explorer")) - start);
  // Only interrupt the exact bundled child of this run's detached shell.
  const children = () =>
    execFileSync("ps", ["-axo", "pid=,ppid=,pgid=,comm="], {
      encoding: "utf8",
    })
      .split("\n")
      .map((line) => line.match(/^\s*(\d+)\s+(\d+)\s+(\d+)\s+(.+)$/))
      .filter(
        (m) =>
          m && +m[2] === shell.pid && +m[3] === shell.pid && m[4] === daemon,
      );
  const onlyChild = () => {
    const matches = children();
    if (matches.length !== 1) throw Error("Expected exactly one test daemon");
    return Number(matches[0][1]);
  };
  const stoppedCheck = async (ms) => {
    await Promise.race([delay(ms), stopped.promise]);
    if (children().length || last === "restored" || last === "starting")
      throw Error("Unexpected relaunch");
  };
  measurements.scenario = scenario;
  if (scenario === "coordinated") {
    const before = onlyChild();
    const settings = await wait("settings");
    const after = await wait("restored");
    const current = await Promise.race([ready(settings), stopped.promise]);
    if (
      !initial.generation ||
      !current.generation ||
      initial.generation === current.generation ||
      before !== onlyChild() ||
      after < settings
    )
      throw Error("Expected a new session in the same process");
    measurements.settingsReturnedMs =
      Math.ceil(settings - start) - measurements.explorerMs;
    console.error("Verified in-place restart");
  }
  measurements.interruptions = [];
  if (dockFirst) {
    if (children().length) throw Error("Shell launched against a ready Dock service");
    for (const key of ["unavailable", "restored"])
      signals.set(key, Promise.withResolvers());
    const lost = performance.now();
    await select("Stop SAGE", "Start SAGE");
    console.error("Dock stopped");
    const shown = await wait("unavailable");
    await stoppedCheck(3000);
    const restart = performance.now();
    await select("Start SAGE", "Stop SAGE");
    const current = await Promise.race([ready(restart), stopped.promise]);
    console.error("Dock ready again");
    const restored = await wait("restored");
    if (
      !initial.generation ||
      !current.generation ||
      current.generation === initial.generation ||
      restored < restart ||
      children().length
    )
      throw Error("Expected a fresh Dock service and direct Explorer return");
    measurements.interruptions.push({
      state: "unavailable",
      lossToHelpMs: Math.ceil(shown - lost),
      startToExplorerMs: Math.ceil(restored - restart),
    });
  }
  if (shellFirst) {
    const pid = onlyChild();
    await openDock();
    quitting.add(dock);
    const exit = once(dock, "exit");
    dock.stdin.write("Quit Dock App Only\n");
    await Promise.race([exit, stopped.promise]);
    await Promise.race([delay(3000), stopped.promise]);
    const current = await Promise.race([ready(start), stopped.promise]);
    if (
      onlyChild() !== pid ||
      !initial.generation ||
      initial.generation !== current.generation ||
      last !== "explorer"
    )
      throw Error("Quitting Dock interrupted the shell service");
  }
  if (dockFirst || shellFirst) {
    // Catch a short-lived competing launch even if lock arbitration hid it.
    const trayLog = await readFile(home + "/sage.log", "utf8");
    measurements.dockLaunches =
      trayLog.split("[sage-tray] starting daemon ").length - 1;
    if (measurements.dockLaunches !== (dockFirst ? 2 : 0))
      throw Error("Unexpected Dock launch count");
  }
  const count = dockFirst || shellFirst ? 0 : scenario === "exhaust" ? 4 : 1;
  for (let i = 0; i < count; i++) {
    const pid = onlyChild();
    for (const key of ["retrying", "unavailable", "restored", "exhausted"])
      signals.set(key, Promise.withResolvers());
    const lost = performance.now();
    process.kill(pid, scenario === "stop" ? "SIGTERM" : "SIGKILL");
    const state =
      scenario === "stop" ? "unavailable" : i === 3 ? "exhausted" : "retrying";
    const shown = await wait(state);
    const row = { state, lossToHelpMs: Math.ceil(shown - lost) };
    measurements.interruptions.push(row);
    if (state !== "retrying") {
      await stoppedCheck(state === "exhausted" ? 9000 : 3000);
      break;
    }
    if (scenario === "handoff") launch(daemon, ["serve"], env).stdout.resume();
    await Promise.race([ready(shown), stopped.promise]);
    const restored = await wait("restored");
    row.lossToExplorerMs = Math.ceil(restored - lost);
    if (scenario === "handoff") {
      await delay(3000);
      if (children().length)
        throw Error("Competed with an external replacement");
    } else if (onlyChild() === pid || restored - lost < 2000 * 2 ** i)
      throw Error("Expected replacement after backoff");
  }
  const log = await readFile(home + "/logs/sage.log", "utf8").catch((error) => {
    if (dockFirst && error.code === "ENOENT") return "";
    throw error;
  });
  measurements.launches =
    log.split("--- SAGE native shell daemon launch ---").length - 1;
  console.log(JSON.stringify(measurements));
  const expectedLaunches = {
    "dock-first": 0,
    "shell-first": 1,
    automatic: 2,
    coordinated: 2,
    handoff: 1,
    stop: 1,
    exhaust: 4,
  };
  if (measurements.launches !== expectedLaunches[scenario])
    throw Error("Unexpected shell launch count");
  if (!dockFirst && measurements.startingMs === undefined)
    throw Error("Missing initial recovery observation");
  if (
    scenario !== "stop" &&
    measurements.interruptions.some((r) => r.lossToHelpMs > 2000)
  )
    throw Error("Recovery exceeded two seconds");
} finally {
  controller.abort();
  clearTimeout(timer);
  for (const s of sockets) if (s.listening) s.close();
  for (const child of groups) if (child.pid) await stop(child);
  await rm(home, { recursive: true, force: true });
}
