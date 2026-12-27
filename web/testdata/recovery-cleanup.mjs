// A Swift Process can own a different process group from its parent.
// Let the Dock delegate reap its daemon before discarding the test home.
import { execFileSync } from "node:child_process";
import { once } from "node:events";

async function finishDock(dock, quitting, deadline) {
  if (dock.exitCode === 0 && quitting.has(dock)) return; // Quit Dock App Only
  if (dock.exitCode !== null || dock.signalCode !== null)
    throw Error("Recovery Dock exited before cleanup");
  quitting.add(dock);
  const exited = once(dock, "exit", { signal: deadline });
  dock.stdin.end();
  const [code, signal] = await exited;
  if (code !== 0)
    throw Error("Recovery Dock shutdown failed: " + (signal ?? code));
}

export async function stopRecoveryGroups(
  groups, dock, quitting, stop, deadline = AbortSignal.timeout(55_000),
) {
  // A scenario timeout may have already rejected the test's stopped promise.
  // Use an independent deadline longer than the delegate's 45s quit grace.
  const failures = [];
  if (dock?.pid) {
    try {
      await finishDock(dock, quitting, deadline);
    } catch (error) {
      failures.push(error);
    }
  }
  for (const child of groups) {
    if (!child.pid) continue;
    if (child === dock && (child.exitCode !== null || child.signalCode !== null))
      continue;
    try {
      await stop(child);
    } catch (error) {
      failures.push(error);
    }
  }
  if (failures.length)
    throw new AggregateError(failures, "Recovery shutdown unconfirmed; retaining profile");
}

export function verifyDockShutdown(home) {
  // serve holds this lock even across exec. All launchers must be gone first.
  // Do not create the file, follow a symlink or delete anything on failure.
  execFileSync("python3", [
    "-IB", "-c",
    `import fcntl, os, stat, sys
path = os.path.join(sys.argv[1], "sage.instance.lock")
fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
held = os.fstat(fd)
if not stat.S_ISREG(held.st_mode) or held.st_uid != os.getuid():
    raise RuntimeError("Unexpected recovery lock")
fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
if not os.path.samestat(held, os.lstat(path)):
    raise RuntimeError("Replaced recovery lock")`,
    home,
  ], { timeout: 5000, stdio: "pipe" });
}
