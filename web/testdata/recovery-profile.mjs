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
  const report = (name) => {
    document.title = "PROFILE:" + name;
  };
  if (location.protocol === "tauri:") {
    let reported = "";
    async function check() {
      const state = document.querySelector(".state:target")?.id || "starting";
      const heading = "#" + state + "-title";
      const help =
        state === "retrying" ? "#retrying summary" : "#support summary";
      if (
        reported !== state &&
        visible(heading) &&
        document.activeElement === document.querySelector(heading) &&
        visible(help)
      ) {
        await frame();
        if (visible(heading) && visible(help)) {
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
    let switched = false,
      closed = false;
    function check() {
      if (first && !closed && visible('[aria-label="Close setup"]')) {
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
  .on_document_title_changed(|_, title| {
      match title.as_str() {
          "PROFILE:retrying" | "PROFILE:exhausted" |
          "PROFILE:starting" | "PROFILE:unavailable" | "PROFILE:explorer" |
          "PROFILE:restored" => println!("{}", title),
          _ => (),
      }
  })`,
  ),
);
