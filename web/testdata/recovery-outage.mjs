// Only run against the instrumented, disposable macOS build.
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { observeReady } from "./atlas-startup.mjs";

const scenario = process.argv[3] || "automatic";
if (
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
function launch(path, args, env) {
  const child = spawn(path, args, {
    env,
    detached: true,
    stdio: ["ignore", "pipe", "ignore"],
  });
  groups.push(child);
  child.once("error", stopped.reject);
  child.once("exit", () =>
    stopped.reject(Error("Unexpected exit after " + last)),
  );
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
  const start = performance.now();
  const shell = launch(contents + "/MacOS/sage-shell", [], env);
  createInterface({ input: shell.stdout }).on("line", (line) => {
    if (!line.startsWith("PROFILE:")) return;
    last = line.slice(8);
    if (scenario === "coordinated") console.error("Window:", last);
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
  const ready = (since) =>
    observeReady(home, "http://" + rest, since, controller.signal);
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
  const count = scenario === "exhaust" ? 4 : 1;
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
  const log = await readFile(home + "/logs/sage.log", "utf8");
  measurements.launches =
    log.split("--- SAGE native shell daemon launch ---").length - 1;
  console.log(JSON.stringify(measurements));
  const expectedLaunches = {
    automatic: 2,
    coordinated: 2,
    handoff: 1,
    stop: 1,
    exhaust: 4,
  };
  if (measurements.launches !== expectedLaunches[scenario])
    throw Error("Unexpected shell launch count");
  if (measurements.startingMs === undefined)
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
