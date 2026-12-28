// Identical in-page workload for WKWebView and headless Chromium. Only
// count callbacks which actually drew the brain surface.
(() => {
  const send = (text) => {
    if (window.atlasReport) return window.atlasReport(text);
    const bridge = window.webkit?.messageHandlers?.result;
    if (bridge) bridge.postMessage(text);
    else console.log(text);
  };
  const assert = (ok, message) => {
    if (!ok) throw Error(message);
  };
  const raf = requestAnimationFrame.bind(window);
  let samples = [];
  window.requestAnimationFrame = (callback) =>
    raf((t) => {
      const frames = window.framesDrawn;
      const start = performance.now();
      callback(t);
      if (window.framesDrawn > frames)
        samples.push([t, performance.now() - start, start]);
    });
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  const frame = () =>
    new Promise((resolve, reject) => {
      if (document.hidden)
        return reject(
          Error("Need a visible desktop (hidden before animation frame)"),
        );
      let id = 0;
      const onVisibility = () => {
        if (!document.hidden) return;
        cancelAnimationFrame(id);
        document.removeEventListener("visibilitychange", onVisibility);
        reject(
          Error(
            "Need a visible desktop (hidden while waiting for animation frame)",
          ),
        );
      };
      document.addEventListener("visibilitychange", onVisibility);
      id = raf((t) => {
        document.removeEventListener("visibilitychange", onVisibility);
        resolve(t);
      });
    });
  const find = (s) => document.querySelector(s);
  const set = (el, value, type = "change") => {
    el.value = value;
    el.dispatchEvent(new Event(type, { bubbles: true }));
  };
  const button = (name) =>
    [...document.querySelectorAll("button")].find(
      (b) => b.textContent.trim() === name,
    );
  async function until(test, label) {
    const end = performance.now() + 4000;
    while (!test()) {
      if (performance.now() >= end)
        throw Error(typeof label === "function" ? label() : label);
      await wait(40);
    }
  }
  async function idle(label) {
    await wait(160);
    const n = window.framesDrawn;
    await wait(250);
    assert(window.framesDrawn === n, label + " still drawing");
  }
  async function run() {
    if (window.atlasGate) await window.atlasGate;
    window.atlasPhase?.("load");
    const size =
      window.atlasSize ??
      Number(new URLSearchParams(location.search).get("size"));
    await until(
      () => window.framesDrawn > 0,
      () =>
        "surface unavailable: " +
        JSON.stringify({
          visibility: document.visibilityState,
          explorer: !!find(".memory-explorer"),
          records: document.querySelectorAll(".mx-list button").length,
          canvas: !!find(".mx-map canvas"),
          alert: !!find('[role="alert"]'),
          draws: window.framesDrawn,
        }),
    );
    window.atlasPhase?.("first-draw");
    const canvas = find(".mx-map canvas");
    const results = {
      size,
      viewport: [innerWidth, innerHeight],
      scale: devicePixelRatio,
      canvas: [canvas.width, canvas.height],
    };
    assert(
      document.querySelectorAll(".mx-list button").length === size,
      "Wrong graph size",
    );
    assert(!document.hidden && canvas.width > 0, "Need a visible desktop");
    async function sample(name, action) {
      window.atlasPhase?.(name);
      samples = [];
      const beganWall = Date.now();
      const began = performance.now();
      await action();
      const endedWall = Date.now();
      const rows = samples;
      assert(rows.length > 3, "No sustained drawing for " + name);
      const p95 = (a) =>
        +a.sort((x, y) => x - y)[Math.floor(a.length * 0.95)].toFixed(2);
      const gaps = rows.slice(1).map((row, i) => row[0] - rows[i][0]);
      results[name] = {
        frames: rows.length,
        window: [beganWall, endedWall],
        first: +(rows[0][2] - began).toFixed(2),
        medianGap: +gaps
          .toSorted((x, y) => x - y)
          [Math.floor(gaps.length / 2)].toFixed(2),
        maxGap: +Math.max(...gaps).toFixed(2),
        p95: p95(rows.map((r) => r[1])),
        gap95: p95(gaps),
        over25: gaps.filter((g) => g > 25).length,
        over100: gaps.filter((g) => g > 100).length,
      };
      // Preserve callback timestamps and costs outside the measured loop.
      // These are drawing callbacks, not compositor presentation times.
      if (window.atlasTrace)
        results[name].draws = rows.map(([timestamp, cost, start]) => [
          timestamp - rows[0][0],
          cost,
          start - began,
        ]);
    }
    find(".mx-options-toggle").click();
    await until(() => find(".mx-options"), "options unavailable");
    const flow = find('.mx-options option[value="repeat"]')?.parentElement;
    // Synthetic events have no native pointer stream to capture. The real
    // pointer handlers still update the camera, interruption and inertia.
    canvas.setPointerCapture = () => {};
    const pointer = (type, x, y) =>
      canvas.dispatchEvent(
        new PointerEvent(type, {
          pointerId: 1,
          isPrimary: true,
          button: 0,
          bubbles: true,
          clientX: x,
          clientY: y,
        }),
      );
    if (flow) {
      set(flow, "repeat");
      await wait(400);
      await sample("flow", () => wait(1500));
      await sample("focus", async () => {
        document.querySelectorAll(".mx-list button")[1].click();
        await wait(650);
        assert(
          find("aside blockquote").textContent === "Finding " + (size - 2),
          "Wrong record selected",
        );
      });
      await sample("spin", async () => {
        button("Auto-rotate").click();
        await wait(1500);
      });
      await sample("drag", async () => {
        pointer("pointerdown", 200, 150);
        for (let i = 1; i <= 60; i++) {
          pointer("pointermove", 200 + (i * 220) / 60, 150 + (i * 35) / 60);
          await frame();
        }
      });
      pointer("pointerup", 420, 185);
      assert(button("Auto-rotate"), "Drag did not interrupt spin");
      await sample("zoom", async () => {
        find('[aria-label="Zoom in"]').click();
        await wait(900);
      });
      const slider = find('[aria-label="Creation time"]');
      set(slider, String(size - 4), "input");
      await frame();
      await sample("playback", async () => {
        button("Play").click();
        await wait(2700);
      });
      assert(
        +slider.value === size - 2,
        "Wrong playback position " + slider.value,
      );
      button("Pause").click();
      set(flow, "off");
      await idle("After playback");
      // Exercise the same change listeners as the OS preference without
      // altering the operator's settings.
      set(flow, "repeat");
      await frame();
      button("Auto-rotate").click();
      await frame();
      reduced = true;
      preference.dispatchEvent(new Event("change"));
      await until(
        () => !find('.mx-options option[value="repeat"]')?.parentElement,
        "Reduce Motion not applied",
      );
      results.motion = "simulated change";
    } else {
      assert(preference.matches, "Link flow unavailable");
      results.motion = "system reduced";
    }
    await idle("Reduce Motion");
    // Observe one post-measurement redraw. The atlas paints unselected
    // memories in list order, then paints the selection last.
    const dots = [];
    const ctx = canvas.getContext("2d");
    const arc = ctx.arc;
    ctx.arc = function (x, y, r, ...args) {
      if (r === 2.4 || r === 4.5) dots.push({ x, y });
      return arc.call(this, x, y, r, ...args);
    };
    const before = window.framesDrawn;
    canvas.dispatchEvent(
      new KeyboardEvent("keydown", { key: "ArrowLeft", bubbles: true }),
    );
    await until(() => window.framesDrawn > before, "No reduced motion redraw");
    await idle("Keyboard");
    assert(window.framesDrawn === before + 1, "Inertia under reduced motion");
    ctx.arc = arc;
    const others = document.querySelectorAll(
      '.mx-list button[aria-pressed="false"]',
    );
    assert(
      dots.length === others.length && dots.length > 0,
      "Painted point count differs from list",
    );
    const rect = canvas.getBoundingClientRect();
    const i = dots.findIndex(
      (p) =>
        p.x > 20 && p.x < rect.width - 20 && p.y > 40 && p.y < rect.height - 60,
    );
    assert(i >= 0, "No visible point to inspect");
    const expected = others[i].querySelector("span").textContent;
    for (const event of ["pointerdown", "pointerup"])
      pointer(event, rect.left + dots[i].x, rect.top + dots[i].y);
    await until(
      () => find("aside blockquote").textContent === expected,
      "Picking after motion selected the wrong record",
    );
    await idle("Point selection");
    results.picked = expected;
    send("ATLAS " + JSON.stringify(results));
  }
  const media = window.matchMedia.bind(window);
  const query = "(prefers-reduced-motion: reduce)";
  let reduced = media(query).matches;
  const preference = new EventTarget();
  Object.defineProperty(preference, "matches", { get: () => reduced });
  window.matchMedia = (q) => (q === query ? preference : media(q));
  const start = () =>
    run()
      .then(() => {
        window.profileEnd = "PASS";
        send(
          window.webkit?.messageHandlers?.result
            ? "PASS: Explorer WebKit"
            : "PASS: Explorer Chromium",
        );
      })
      .catch((err) => {
        window.profileEnd = "FAIL: " + err.message;
        send(window.profileEnd);
      });
  if (document.readyState === "complete") start();
  else window.addEventListener("load", start, { once: true });
})();
