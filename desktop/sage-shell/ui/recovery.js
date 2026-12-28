(() => {
  "use strict";

  function announceState(initial) {
    const state =
      document.querySelector(".state:target") ||
      document.getElementById("starting");
    const heading = state.querySelector("h1");
    document.title = heading.textContent + " · SAGE";
    // Preserve earlier interaction only if it is still visible. A direct
    // fragment can hide Starting's help or scroll the page by itself.
    const active = document.activeElement;
    if (initial && (
      (active !== document.body && active?.getClientRects().length) ||
      document.querySelector("details[open]")?.getClientRects().length ||
      (!location.hash && window.scrollY > 0)
    )) return;
    document.querySelectorAll("details[open]").forEach((panel) => {
      panel.open = false;
    });
    heading.focus({ preventScroll: true });
    window.scrollTo(0, 0);
  }
  window.addEventListener("hashchange", () => announceState(false));
  // Starting is visible now. Only wait if WebKit hasn't resolved a fragment.
  if (location.hash && !document.querySelector(".state:target")) {
    window.addEventListener("load", () => announceState(true), { once: true });
  } else {
    announceState(true);
  }

  const raw = new URLSearchParams(window.location.search).get("browser");
  if (!raw) return;

  try {
    const url = new URL(raw);
    const loopback = ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname);
    const safe =
      url.protocol === "http:" &&
      loopback &&
      url.port !== "" &&
      url.username === "" &&
      url.password === "" &&
      url.pathname === "/ui/" &&
      url.search === "" &&
      url.hash === "";
    if (!safe) return;
    for (const link of document.querySelectorAll("#browser-fallback, #version-browser")) {
      link.href = url.href;
      link.hidden = false;
    }
  } catch (_) {
    // Malformed fallback input stays hidden. Rust performs the authoritative
    // validation; this renderer-side check is defense in depth only.
  }
})();
