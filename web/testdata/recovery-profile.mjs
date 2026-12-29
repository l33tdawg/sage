// Build instrumentation only in a disposable copy of the native shell.
import { constants } from "node:fs";
import { lstat, open, realpath } from "node:fs/promises";
import { resolve } from "node:path";

// Runs before the bundled recovery document or the daemon's embedded UI.
// Only fixed milestones cross the window boundary, never page content.
function observe(startingMarker) {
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
    document.title = name === "starting" ? startingMarker : "PROFILE:" + name;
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
      } else if (
        first &&
        !switched &&
        document.querySelector(".mri-wrap") &&
        visible('[aria-label="Memory explorer"]')
      ) {
        switched = true;
        document.querySelector('[aria-label="Memory explorer"]').click();
      } else if (
        first &&
        !switched &&
        document.querySelector(".mri-wrap") &&
        visible(".mx-menu")
      ) {
        document.querySelector(".mx-menu").click();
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

// Pin both inputs before inspecting or instrumenting them. Never reopen a
// checked pathname for writing, even if a checkout entry is replaced.
async function checkSource({ path, file }) {
  const held = await file.stat({ bigint: true });
  const named = await lstat(path, { bigint: true });
  if (!held.isFile() || held.nlink !== 1n ||
      held.dev !== named.dev || held.ino !== named.ino ||
      (await realpath(path)) !== path)
    throw Error("Expected an unshared source in the disposable checkout");
}

async function updateSources() {
  const inputs = [];
  try {
    for (const name of ["main.rs", "webview_network.rs"]) {
      const path = dir + "/src/" + name;
      const file = await open(path, constants.O_RDWR | constants.O_NOFOLLOW | constants.O_NONBLOCK);
      const input = { path, file };
      inputs.push(input);
      await checkSource(input);
      input.source = await file.readFile("utf8");
      if (input.source.includes("PROFILE:") || input.source.includes("profile_mark("))
        throw Error("Expected clean shell sources");
    }

    // Validate every profiling anchor and both files before the first write.
    const result = instrument(inputs[0].source, inputs[1].source);
    for (const input of inputs) await checkSource(input);
    for (const [index, { file }] of inputs.entries()) {
      const data = Buffer.from(result[index]);
      const { bytesWritten } = await file.write(data, 0, data.length, 0);
      if (bytesWritten !== data.length) throw Error("Incomplete profiling write");
      await file.truncate(data.length);
    }
  } finally {
    await Promise.all(inputs.map(({ file }) => file.close()));
  }
}

function once(source, anchor, replacement) {
  if (source.split(anchor).length !== 2)
    throw Error("Missing or ambiguous profiling anchor: " + anchor);
  return source.replace(anchor, () => replacement);
}

function instrument(main, network) {
  // Only native code emits these clocks. They share an origin in main, not
  // the runner's pre-spawn origin. The Mac window now exists before the
  // first request to attach a confined WebView. These markers still track
  // the web document; only the installed observer can time native Help.
  main = once(main, "fn main() {", `
fn profile_mark(phase: &'static str) {
    static CLOCK: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    let us = CLOCK.get_or_init(Instant::now).elapsed().as_micros();
    println!("QA_STAGE:{phase}:{us}");
}

fn main() {
    profile_mark("main");`);
  for (const [anchor, before, after] of [
    ["let context = tauri::generate_context!();", null, "context"],
    ["app.set_menu(build_app_menu(app.handle())?)?;", null, "menu"],
    ["let deep_session = Arc::clone(&session);", "supervisorReady"],
    ["let confinement = webview_network::configuration(pending_rule)?;", null, "confined"],
    ["let frame = window::startup(app)?;", "windowBuild", "windowBuilt"],
  ]) {
    const mark = (name) => name && `profile_mark("${name}");`;
    const indent = main.slice(0, main.indexOf(anchor)).split("\n").at(-1);
    const lines = [mark(before), anchor, mark(after)].filter(Boolean);
    main = once(main, anchor, lines.join("\n" + indent));
  }
  const begin = "webview_network::begin_content_rule()?";
  main = once(main, begin, '{ profile_mark("configuration"); ' + begin + " }");
  const compile = "store.compileContentRuleListForIdentifier_encodedContentRuleList_completionHandler(";
  network = once(network, compile, 'crate::profile_mark("compile");\n        ' + compile);
  const compiled = "*result_slot.borrow_mut() = Some(result);";
  network = once(network, compiled, compiled + '\n            crate::profile_mark("compiled");');

  // Tauri maps App("index.html") to tauri://localhost on macOS. The
  // custom scheme can have an empty path. Never count later recovery URLs.
  const load = ".on_page_load(move |_window, page| {";
  main = once(main, load, load + `
                        let url = page.url();
                        if bundled_asset_url(url) && url.port().is_none()
                            && matches!(url.path(), "" | "/" | "/index.html")
                            && url.fragment().is_none() && url.query().is_none() {
                            if matches!(page.event(), tauri::webview::PageLoadEvent::Started) {
                                profile_mark("documentStarted");
                            } else {
                                profile_mark("documentFinished");
                            }
                        }`);

  // A plain page title cannot forge the initial focused-help observation.
  // Only the injected observer knows this per-launch marker before reporting it.
  const builder = "let window = window\n        .on_navigation(";
  main = once(main, builder, `let starting_marker = format!("PROFILE:starting-{:016x}",
                    getrandom::u64().expect("profile marker"));
                let window = window
  .initialization_script(r###"(${observe})("__STARTING__");"###.replace("__STARTING__", &starting_marker))
  .on_document_title_changed(move |window, title| {
      if title == starting_marker {
          profile_mark("focusedHelp");
          println!("PROFILE:starting");
          return;
      }
      if title == "PROFILE:explorer" && std::env::var("SAGE_RECOVERY_TEST").as_deref() == Ok("coordinated") {
          let address = std::env::var("REST_ADDR").unwrap();
          let url = window.url().unwrap();
          if address.starts_with("127.0.0.1:") && url.origin().ascii_serialization() == format!("http://{}",address) {
              window.eval(r###"(${restart})().catch(() => document.title = 'PROFILE:failed restart');"###).unwrap();
          }
      }
      if title.starts_with("PROFILE:heartbeat ") && title.len() <= 160 {
          let Ok(beat) = serde_json::from_str::<serde_json::Value>(&title["PROFILE:heartbeat ".len()..])
              else { return; };
          if let (Some(state), Some(hidden), Some(visibility)) =
              (beat["state"].as_str(), beat["hidden"].as_bool(), beat["visibility"].as_str()) {
              if matches!(state, "unreported" | "starting" | "settings" | "slow-start" |
                  "dashboard-delayed" | "locked" | "draining" | "failed" | "unavailable" |
                  "retrying" | "exhausted" | "version-mismatch" | "incompatible" |
                  "locked-vault" | "explorer" | "restored")
                  && matches!(visibility, "visible" | "hidden" | "prerender") {
                  println!("PROFILE:heartbeat {}", serde_json::json!({
                      "state": state, "hidden": hidden, "visibility": visibility
                  }));
              }
          }
          return;
      }
      match title.as_str() {
          "PROFILE:settings" | "PROFILE:failed restart" |
          "PROFILE:slow-start" | "PROFILE:dashboard-delayed" |
          "PROFILE:locked" | "PROFILE:draining" | "PROFILE:failed" |
          "PROFILE:unavailable" | "PROFILE:retrying" | "PROFILE:exhausted" |
          "PROFILE:version-mismatch" | "PROFILE:incompatible" |
          "PROFILE:locked-vault" |
          "PROFILE:explorer" | "PROFILE:restored" => println!("{}", title),
          _ => (),
      }
  })
        .on_navigation(`);
  return [main, network];
}

await updateSources();
