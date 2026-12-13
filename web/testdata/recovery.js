// Run in the nonpersistent Mac WKWebView at 200% zoom.
window.addEventListener("load", async () => {
  const report = (text) =>
    window.webkit.messageHandlers.result.postMessage(text);
  const frame = () => new Promise((resolve) => requestAnimationFrame(resolve));
  try {
    for (const state of [
      "locked",
      "draining",
      "slow-start",
      "unavailable",
      "retrying",
      "exhausted",
      "failed",
      "incompatible",
      "starting",
    ]) {
      if (state !== "locked") location.hash = state;
      report("Checking: recovery " + state);
      const heading = document.getElementById(state + "-title");
      const end = performance.now() + 3000;
      do {
        await frame();
      } while (document.activeElement !== heading && performance.now() < end);
      const shown = [...document.querySelectorAll(".state")].filter(
        (el) => el.offsetWidth,
      );
      if (
        document.hidden ||
        shown.length !== 1 ||
        shown[0].id !== state ||
        document.activeElement !== heading ||
        !document.title.startsWith(heading.textContent)
      )
        throw Error("Missing visible, focused recovery state: " + state);
      const help = [...document.querySelectorAll("details")].find(
        (el) => el.offsetWidth,
      );
      if (help) {
        if (help.open) throw Error("Stale instructions: " + state);
        help.querySelector("summary").click();
        await frame();
        if (!help.open) throw Error("Help did not expand: " + state);
      }
      if (document.documentElement.scrollWidth > innerWidth + 1)
        throw Error("Recovery requires horizontal scrolling: " + state);
    }
    report("PASS: Explorer WebKit");
  } catch (error) {
    report("FAIL: " + error.message);
  }
});
