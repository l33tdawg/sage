// Build instrumentation only in a disposable copy of the native shell.
import { readFile, writeFile } from "node:fs/promises";
import { resolve } from "node:path";

// Runs before the bundled recovery document or the daemon's embedded UI.
// Only fixed milestones cross the window boundary, never page content.
function observe() {
  if (window !== top) return;
  const frame = () => new Promise((resume) => requestAnimationFrame(resume));
  const visible = (selector) => {
    const el = document.querySelector(selector);
    if (!el || document.hidden || el.disabled) return false;
    const { x, y, width, height } = el.getBoundingClientRect();
    return (
      width &&
      height &&
      el.contains(document.elementFromPoint(x + width / 2, y + height / 2))
    );
  };
  let reported = "";
  let heartbeatTimer;
  let heartbeatDelay;
  const beat = () => {
    document.title =
      "PROFILE:heartbeat " +
      JSON.stringify({
        state: reported || "unreported",
        hidden: document.hidden,
        visibility: document.visibilityState,
      });
  };
  const scheduleHeartbeat = () => {
    clearTimeout(heartbeatDelay);
    clearInterval(heartbeatTimer);
    heartbeatDelay = setTimeout(() => {
      beat();
      heartbeatTimer = setInterval(beat, 2000);
    }, 2000);
  };
  const report = (name) => {
    reported = name;
    scheduleHeartbeat();
    document.title = "PROFILE:" + name;
  };
  document.addEventListener("visibilitychange", () => {
    scheduleHeartbeat();
    beat();
  });
  if (location.protocol === "tauri:") {
    async function check() {
      const state = document.querySelector(".state:target")?.id || "starting";
      const heading = "#" + state + "-title";
      const fallback =
        state === "version-mismatch"
          ? "#version-browser"
          : state === "incompatible"
            ? "#browser-fallback"
            : null;
      const action =
        state === "dashboard-delayed" ? "#dashboard-delayed a" : fallback;
      const help =
        state === "retrying"
          ? "#retrying summary"
          : state === "locked"
            ? "#locked summary"
            : state === "draining"
              ? "#draining p:last-of-type"
              : action || "#support summary";
      let actionReady = true;
      if (action) {
        const link = document.querySelector(action);
        actionReady = false;
        if (link && !link.hidden && link.href) {
          if (fallback) {
            try {
              const url = new URL(link.href);
              actionReady =
                ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname) &&
                url.protocol === "http:" &&
                url.pathname === "/ui/" &&
                url.search === "" &&
                url.hash === "" &&
                visible(action);
            } catch (_) {
              actionReady = false;
            }
          } else {
            actionReady = visible(action);
          }
        }
      }
      if (
        reported !== state &&
        visible(heading) &&
        document.activeElement === document.querySelector(heading) &&
        visible(help) &&
        actionReady
      ) {
        await frame();
        if (visible(heading) && visible(help) && actionReady) {
          reported = state;
          report(state);
        }
      }
      requestAnimationFrame(check);
    }
    requestAnimationFrame(check);
  } else if (
    location.hostname === "127.0.0.1" &&
    location.pathname === "/ui/"
  ) {
    const first = location.hash === "";
    const returnedToSettings = location.hash === "#/settings";
    let switched = false,
      closed = false;
    function check() {
      const lockInput = document.querySelector("#login-passphrase");
      const lockTitle = [...document.querySelectorAll(".login-title")].find(
        (el) => el.textContent.trim() === "SAGE is Encrypted",
      );
      if (
        visible("#login-passphrase") &&
        lockTitle &&
        document.activeElement === lockInput
      ) {
        report("locked-vault");
        return;
      }
      if (returnedToSettings && visible(".settings-tab")) {
        report("settings");
        location.hash = "#/explore";
      } else if (first && !closed && visible('[aria-label="Close setup"]')) {
        closed = true;
        document.querySelector('[aria-label="Close setup"]').click();
      } else if (first && !switched && visible(".mx-switch")) {
        switched = true;
        document.querySelector(".mx-switch").click();
      } else if (
        location.hash === "#/explore" &&
        visible('[data-tour="domains"]')
      ) {
        report(first ? "explorer" : "restored");
        return;
      }
      requestAnimationFrame(check);
    }
    requestAnimationFrame(check);
  }
}

// Only injected by the temporary build when the runner opts in on its own
// isolated loopback address. Exercise the real confirmation, not an API stub.
async function restart() {
  const reachable = (el) => {
    if (!el || el.disabled) return false;
    el.scrollIntoView({ block: "center" });
    const { x, y, width, height } = el.getBoundingClientRect();
    return width && height &&
      el.contains(document.elementFromPoint(x + width / 2, y + height / 2));
  };
  const click = async (selector, label) => {
    const deadline = performance.now() + 10000;
    while (performance.now() < deadline) {
      await new Promise((resume) => requestAnimationFrame(resume));
      // First-run checks are asynchronous. Setup or the guide can arrive
      // after Explorer reports ready, covering a control about to be clicked.
      const close = document.querySelector(
        '[aria-label="Close setup"], [aria-label="Close guide"]',
      );
      if (reachable(close)) {
        close.click();
        continue;
      }
      const el = [...document.querySelectorAll(selector)].find(
        (node) => !node.disabled &&
          (node.getAttribute("aria-label") === label || node.textContent.trim() === label),
      );
      if (reachable(el)) {
        el.click();
        return;
      }
    }
    const modal = !!document.querySelector('dialog[open], [aria-modal="true"]');
    const present = !!document.querySelector(selector);
    throw Error(label + " " + innerWidth + "x" + innerHeight +
      " present=" + present + " modal=" + modal);
  };
  // A compact Explorer keeps the sidebar inside a closed navigation dialog.
  // Follow the visible controls for both layouts, including on small CI displays.
  if (document.querySelector(".mx-menu")) await click(".mx-menu", "Menu");
  await click(".sidebar-btn", "Settings - node configuration");
  await click(".settings-tab", "Maintenance");
  await click(".settings-row button", "Restart…");
  await click(".cerebrum-confirm-actions button", "Restart SAGE");
}

const dir = resolve(process.argv[2] || "");
if (!/^\/private\/tmp\/sage-outage\.[\w-]+\/desktop\/sage-shell$/.test(dir))
  throw Error("Expected a disposable sage-outage checkout");
const path = dir + "/src/main.rs";
const source = await readFile(path, "utf8");
const anchor = '.title("SAGE")';
if (source.split(anchor).length !== 2 || source.includes("PROFILE:"))
  throw Error("Expected a clean shell source");
await writeFile(
  path,
  source.replace(
    anchor,
    () =>
      anchor +
      `
  .initialization_script(r###"(${observe})();"###)
  .on_document_title_changed(|window, title| {
      if title == "PROFILE:explorer" && std::env::var("SAGE_RECOVERY_TEST").as_deref() == Ok("coordinated") {
          let address = std::env::var("REST_ADDR").unwrap();
          let url = window.url().unwrap();
          if address.starts_with("127.0.0.1:") && url.origin().ascii_serialization() == format!("http://{}",address) {
              window.eval(r###"(${restart})().catch(e => document.title = 'PROFILE:failed ' + e.message);"###).unwrap();
          }
      }
      if title.starts_with("PROFILE:failed ") { println!("{}", title); }
      if title.starts_with("PROFILE:heartbeat ") { println!("{}", title); }
      match title.as_str() {
          "PROFILE:settings" |
          "PROFILE:starting" | "PROFILE:slow-start" | "PROFILE:dashboard-delayed" |
          "PROFILE:locked" | "PROFILE:draining" | "PROFILE:failed" |
          "PROFILE:unavailable" | "PROFILE:retrying" | "PROFILE:exhausted" |
          "PROFILE:version-mismatch" | "PROFILE:incompatible" |
          "PROFILE:locked-vault" |
          "PROFILE:explorer" | "PROFILE:restored" => println!("{}", title),
          _ => (),
      }
  })`,
  ),
);
