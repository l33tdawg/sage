(async () => {
  const report =
    window.reportTauri ||
    window.reportExplorer ||
    ((text) => window.webkit.messageHandlers.result.postMessage(text));
  const find = (selector) => document.querySelector(selector);
  const button = (label) =>
    [...document.querySelectorAll("button")].find(
      (el) => el.textContent.trim() === label && !el.disabled,
    );
  const visibility = {
    state: document.visibilityState,
    changes: [],
  };
  document.addEventListener("visibilitychange", () => {
    visibility.state = document.visibilityState;
    visibility.changes.push({
      state: visibility.state,
      atMs: Math.round(performance.now()),
    });
  });
  // Diagnostics are limited to the retention step. Resource timing is
  // optional in WebKit; never report a request URL, cursor or message text.
  let retention;
  function retentionSnapshot() {
    if (!retention) return "";
    const sent = performance.getEntriesByType("resource")
      .filter(entry => {
        const url = new URL(entry.name);
        return entry.startTime >= retention.start &&
          url.pathname === "/v1/dashboard/pipeline" &&
          url.searchParams.get("direction") === "sent";
      })
      .map(entry => {
        const url = new URL(entry.name);
        return {
          phase: entry.startTime < retention.retry ? "check" : "retry",
          ms: Math.round(entry.duration),
          finished: entry.responseEnd > 0,
          hasCursor: url.searchParams.has("cursor"),
          limit: Number(url.searchParams.get("limit")) || 0,
          cursor: url.searchParams.get("cursor") || "",
        };
      });
    const check = sent.find(entry => entry.phase === "check");
    const retry = sent.find(entry => entry.phase === "retry");
    return {
      hidden: retention.hidden,
      startedHidden: retention.startedHidden,
      visibilityChanges: retention.visibilityChanges,
      offline: retention.offline,
      retryClicked: Number.isFinite(retention.retry),
      elapsedMs: Math.round(performance.now() - retention.start),
      sameCursor: check && retry ? check.cursor === retry.cursor : null,
      timings: sent.map(({ cursor, ...timing }) => timing),
    };
  }
  function retentionTrace() {
    const snapshot = retentionSnapshot();
    return snapshot ? JSON.stringify(snapshot) : "";
  }
  async function until(label, condition, timeout = 8000) {
    report("Checking: " + label);
    const deadline = performance.now() + timeout;
    while (performance.now() < deadline) {
      const value = condition();
      if (value) return value;
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    // WebKit can coalesce consecutive title changes. Send one failure
    // containing only control state, never evidence text or cursor values.
    const evidence = find(".mx-evidence[open]:not(.mx-channels)") || find(".mx-evidence[open]");
    const active = document.activeElement;
    const permissions = find(".fed-permissions-panel");
    const overview = permissions?.querySelector(".fed-access-overview");
    const focusState = active ? {
      tag: active.tagName,
      inDialog: !!active.closest('[role="dialog"]'),
      class: typeof active.className === "string" ? active.className.slice(0, 120) : "",
      label: String(active.getAttribute?.("aria-label") || active.textContent || "")
        .trim().replace(/\s+/g, " ").slice(0, 80),
      connectome: !!active.closest?.(".fed-connectome"),
      connectionToggle: !!active.classList?.contains?.("fed-conn-expand"),
      reviewHeading: active.tagName === "H3" &&
        active.textContent.includes("Review sharing"),
    } : null;
    const permissionsState = permissions ? {
      loading: permissions.textContent.includes("Loading domain permissions"),
      alert: !!permissions.querySelector('[role="alert"]'),
      overview: !!overview,
      review: !!overview?.textContent.includes("review"),
      directory: !!permissions.querySelector(".fed-directory"),
      reviewHeading: !!permissions.querySelector(".fed-agent-review"),
      reviewIdentity: !!permissions.querySelector(".fed-review-identity"),
    } : null;
    const context = "Visibility: " + document.visibilityState +
      "; visibility changes: " + JSON.stringify(visibility.changes) + "; evidence: " +
      (evidence ? JSON.stringify({
        alert: !!evidence.querySelector('[role="alert"]'),
        rows: evidence.querySelectorAll("details").length,
        older: evidence.textContent.includes("Older messages"),
        empty: /No matching messages|No messages remain/.test(evidence.textContent),
        loading: evidence.querySelector('[role="status"]')?.textContent.trim() === "Loading…",
        retry: !![...evidence.querySelectorAll("button")].find(b => b.textContent.trim() === "Try again"),
      }) : "closed") +
      "; focus: " + JSON.stringify(focusState) +
      "; permissions: " + JSON.stringify(permissionsState);
    throw Error("Timed out: " + label + " at " + location.hash + "; " + context + "; " + retentionTrace());
  }
  try {
    async function tooltipSetting() {
      (
        await until("Maintenance settings", () => button("Maintenance"))
      ).click();
      return until("tooltip preference", () =>
        find('[aria-label="Enable contextual tooltips"]'),
      );
    }
    const stage = sessionStorage.getItem("check-display-reload");
    if (stage === "tooltips") {
      const preference = await tooltipSetting();
      if (preference.checked || find(".help-tip-trigger"))
        throw Error("Tooltip preference lost on reload");
      preference.click();
      await until(
        "contextual help enabled again",
        () => preference.checked && find(".settings-page .help-tip-trigger"),
      );
      report(
        window.reportTauri
          ? "PASS: Explorer Tauri"
          : window.reportExplorer
            ? "PASS: Explorer Chromium"
            : "PASS: Explorer WebKit",
      );
      return;
    }
    if (stage === "1") {
      const retry = await until("node unavailable on reload", () =>
        button("Try again"),
      );
      if (document.activeElement !== retry || find(".memory-explorer"))
        throw Error("Startup did not offer focused recovery before Explorer");
      retry.click();
      await until("reopened Explorer", () => find(".mx-list button"));
      if (location.hash !== "#/explore") throw Error("Lost Explorer on retry");
      if (
        document.documentElement.dataset.theme !== "light" ||
        !find('.zoom-large [aria-label="Large text"][aria-pressed="true"]') ||
        !find('[aria-label="Switch to dark theme"]')
      )
        throw Error("Appearance changed on reload");
      if (
        find('[data-tour="search"]').value !== "" ||
        document.querySelectorAll(".mx-list button").length !== 4
      )
        throw Error("The previous filter survived reload");
      await until("stored domain colors", () =>
        find(".mx-domain-key li")?.textContent.includes("review"),
      );
      find(".mx-options-toggle").click();
      await until(
        "reopened map settings",
        () =>
          find('.mx-options [aria-label="Memory colors"]')?.value === "domain",
      );
      if (find(".display-save-status")) throw Error("Display save failed");
      find(".mx-menu")?.click();
      find('[aria-label^="Settings -"]').click();
      const preference = await tooltipSetting();
      if (!preference.checked) throw Error("Missing default help");
      preference.click();
      await until(
        "hide contextual help",
        () => !preference.checked && !find(".help-tip-trigger"),
      );
      sessionStorage.setItem("check-display-reload", "tooltips");
      location.reload();
      return;
    }
    if (!location.hash || location.hash === "#/" || location.hash === "#/brain") {
      find(".mx-menu")?.click();
      (await until("Memory explorer", () => find('[aria-label="Memory explorer"]'))).click();
    }
    await until("memory graph", () => find(".mx-list button"));
    const counts = () => find(".mx-map-summary summary")?.textContent;
    await until(
      "graph counts exclude layout edges",
      () =>
        counts()?.includes("3 memories") &&
        counts().includes("1 link") &&
        counts().includes("1 domain"),
    );
    report("Checking: document visibility " + document.visibilityState);
    if (document.hidden)
      throw Error(
        "The dashboard is hidden. A visible desktop session is required for repair polling and animation frames.",
      );
    await until("aggregate historical repair", () =>
      find(".mx-repair")?.textContent.includes(
        "78 restored · 4 remaining · 1 preserved",
      ),
    );
    if (button("Review records"))
      throw Error("Cannot resolve an active migration");
    {
      const menu = find(".mx-menu");
      menu?.click();
      const importer = find('[aria-label^="Import -"]');
      importer.click();
      const picker = await until("open import", () => find(".mi-pick"));
      const drop = new Event("drop", { bubbles: true, cancelable: true });
      drop.dataTransfer = {
        files: [
          new File(
            [
              JSON.stringify({
                memory_id: "old",
                content: "Restored sample",
                domain_tag: "archive",
                memory_type: "observation",
                status: "committed",
              }),
            ],
            "backup.jsonl",
          ),
        ],
      };
      picker.dispatchEvent(drop);
      (
        await until("check file before upload", () => button("Preview file"))
      ).click();
      (
        await until(
          "review restore",
          () =>
            find(".mx-import")?.textContent.includes("Restored sample") &&
            button("Restore 1 memory"),
        )
      ).click();
      await until(
        "restore receipt",
        () =>
          find(".mi-receipt")?.textContent.includes("Saved locally") &&
          find(".mi-receipt strong")?.textContent === "1",
      );
      find(".mx-import header button").click();
      await until(
        "import focus return",
        () =>
          !find(".mx-import") && document.activeElement === (menu || importer),
      );
    }
    const menu = find(".mx-menu");
    menu?.click();
    const healthButton = find('[aria-label="Node health"]');
    healthButton.focus({ preventScroll: true });
    const hint = await until("node health keyboard hint", () =>
      find("#sage-control-tip"),
    );
    const bounds = hint.getBoundingClientRect();
    if (
      !hint.textContent.includes("consensus") ||
      healthButton.getAttribute("aria-describedby") !== hint.id ||
      !bounds.width ||
      bounds.left < 0 ||
      bounds.top < 0 ||
      bounds.right > innerWidth ||
      bounds.bottom > innerHeight ||
      !hint.contains(
        document.elementFromPoint(bounds.left + 10, bounds.top + 10),
      )
    )
      throw Error("Node health explanation obscured or disconnected");
    healthButton.dispatchEvent(
      new KeyboardEvent("keydown", { key: "Escape", bubbles: true }),
    );
    if (hint.isConnected || healthButton.hasAttribute("aria-describedby"))
      throw Error("Dismissed explanation still attached");
    healthButton.click();
    await until("node health from dashboard", () =>
      [
        "Node healthy",
        "tour-chain",
        "375",
        "Single node",
        "Aster",
        "Linked nodes",
        "South",
        "Keyword only",
      ].every((label) => find(".mx-health")?.textContent.includes(label)),
    );
    find(".nh-validators summary").click();
    await until(
      "validator identity and exact voting power",
      () =>
        find(".nh-validators code")?.textContent === "0".repeat(64) &&
        find(".nh-validators li").textContent.includes("Voting power · 21") &&
        find(".mx-health").textContent.includes("376"),
    );
    find(".mx-health header button:last-child").click();
    await until(
      "node health focus return",
      () =>
        !find(".mx-health") &&
        document.activeElement === (menu || healthButton),
    );
    const canvas = await until("brain canvas", () => find(".mx-map canvas"));
    // Read actual pixels rather than treating a mounted canvas as a frame.
    const sample = document.createElement("canvas");
    sample.width = sample.height = 64;
    const ctx = sample.getContext("2d");
    function frame() {
      ctx.clearRect(0, 0, 64, 64);
      ctx.drawImage(canvas, 0, 0, 64, 64);
      return ctx.getImageData(0, 0, 64, 64).data;
    }
    await until("painted brain (" + document.visibilityState + ")", () =>
      frame().some((value) => value > 0),
    );
    const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
    await wait(1250);
    const first = frame();
    await wait(250);
    if (!frame().every((value, i) => value === first[i]))
      throw Error("Camera not idle before rotation");
    canvas.focus();
    canvas.dispatchEvent(
      new KeyboardEvent("keydown", { key: "ArrowRight", bubbles: true }),
    );
    await until("camera rotation", () =>
      frame().some((value, i) => value !== first[i]),
    );
    await wait(1250);
    const settled = frame();
    await wait(250);
    if (!frame().every((value, i) => value === settled[i]))
      throw Error("Brain still moving after keyboard rotation");
    const divider = find(".mx-column-divider");
    if (matchMedia("(max-width: 940px)").matches) {
      if (
        divider.offsetWidth ||
        find(".mx-layout").scrollWidth > find(".mx-layout").clientWidth + 1
      )
        throw Error("Zoomed inspector did not stack");
    } else {
      const details = find(".mx-layout aside");
      const before = details.offsetWidth;
      const resize = (key) =>
        divider.dispatchEvent(
          new KeyboardEvent("keydown", { key, bubbles: true }),
        );
      resize("ArrowLeft");
      await until(
        "wider inspection panel",
        () => details.offsetWidth === before + 16,
      );
      resize("Enter");
      await until(
        "restored inspection panel",
        () => details.offsetWidth === before,
      );
    }
    find(".mx-options-toggle").click();
    const surface = await until("brain options", () =>
      find('.mx-options [aria-label="Brain surface opacity"]'),
    );
    // At 200% zoom the options can push the whole canvas below the fold.
    // Bring it back into the paintable region before sampling changed pixels.
    async function showCanvas() {
      let visible = false;
      const observer = new IntersectionObserver((entries) => {
        visible = entries[entries.length - 1].intersectionRatio > 0;
      }, { threshold: 0.01 });
      observer.observe(canvas);
      try {
        await until("brain in view after display change", () => {
          if (visible && !document.hidden) return true;
          canvas.scrollIntoView({ block: "center", behavior: "instant" });
        });
      } finally {
        observer.disconnect();
      }
    }
    surface.value = "0";
    surface.dispatchEvent(new Event("input", { bubbles: true }));
    await until("opacity set", () =>
      surface.getAttribute("aria-valuetext") === "0%",
    );
    await showCanvas();
    await until("surface hidden", () =>
      frame().some((value, i) => value !== settled[i]),
    );
    if (!frame().some((value) => value > 0))
      throw Error("Hiding the surface hid memory points");
    const singleColor = frame();
    const colors = find('.mx-options [aria-label="Memory colors"]');
    colors.value = "domain";
    colors.dispatchEvent(new Event("change", { bubbles: true }));
    await until("domain colors in the map", () =>
      find(".mx-domain-key li")?.textContent.includes("review"),
    );
    await until("domain points painted", () =>
      frame().some((value, i) => value !== singleColor[i]),
    );
    const byDomain = frame();
    button("Show corroborations").click();
    await until("corroboration point sizes", () =>
      frame().some((value, i) => value !== byDomain[i]),
    );
    const signals = find('.mx-options [aria-label="Highlight memories"]');
    for (const mode of ["confidence", "age"]) {
      const prior = frame();
      signals.value = mode;
      signals.dispatchEvent(new Event("change", { bubbles: true }));
      await until(
        mode + " highlighted",
        () => find(".mx-signal-key") && frame().some((v, i) => v !== prior[i]),
      );
    }
    await wait(520);
    const ages = frame();
    await wait(150);
    if (!frame().every((v, i) => v === ages[i]))
      throw Error("Age layout still moving");
    button("Reset display").click();
    await until("opacity reset", () =>
      surface.getAttribute("aria-valuetext") === "100%",
    );
    await showCanvas();
    await until("restored surface", () =>
      frame().every((value, i) => value === settled[i]),
    );
    find(".mx-options-toggle").click();
    let search = find('[data-tour="search"]');
    search.value = "Atlas";
    search.dispatchEvent(new Event("input", { bubbles: true }));
    await until("selection", () =>
      find("aside blockquote")?.textContent.includes("Original finding"),
    );
    canvas.scrollIntoView({ block: "center", behavior: "instant" });
    button("Center").click();
    await until("selection at brain center", () => {
      const pixels = canvas.getContext("2d");
      const x = Math.floor(canvas.width / 2),
        y = Math.floor(canvas.height / 2);
      // The selected memory is drawn last, with an opaque 6px core.
      const core = pixels.getImageData(x - 2, y - 2, 5, 5).data;
      return core.every((v, i) => v >= [80, 206, 255, 255][i % 4]);
    });
    if (!find("aside blockquote").textContent.includes("Original finding"))
      throw Error("Center changed the selected memory");
    button("Reset view").click();
    const browse = button("Browse domains");
    browse.click();
    const domain = await until("review domain", () =>
      find(".mx-domain-list button"),
    );
    if (!domain.textContent.includes("review"))
      throw Error("Review domain missing");
    button("Check sharing").click();
    await until("separate incoming and outgoing sharing", () => {
      const offer = find('[aria-label="What you offer other networks"]');
      return offer?.textContent.includes("South") &&
        offer.textContent.includes("review") &&
        offer.textContent.includes("Read only") &&
        find('[aria-label="What other networks offer you"]')?.textContent.includes("South · Read · Network ID · south");
    });
    find('[aria-label="Review sharing with South · south"]').click();
    await until("review exact network", () =>
      document.activeElement.textContent.includes("Review sharing with South · south") &&
      document.activeElement.tagName === "H3" &&
      find("#fed-connection-south .fed-access-overview")?.textContent.includes("review"),
    );
    const networkBoard = find(".fed-connectome");
    networkBoard.closest("details").open = true;
    const tool = name => [...networkBoard.querySelectorAll("button")].find(el => el.textContent.trim() === name);
    tool("3D").click();
    const logFilter = await until("federation activity filter", () =>
      networkBoard.querySelectorAll(".fc-activity-row").length === 2 && networkBoard.querySelector(".fc-log-filter select"));
    tool("Network tour").click();
    for (const heading of ["Choose how", "Who can find", "Check the connection", "Choose a network", "Read recent", "Trace a message"]) {
      await until("activity guide: " + heading, () => networkBoard.querySelector(".mx-coach h2")?.textContent.startsWith(heading));
      networkBoard.querySelector(heading === "Trace a message" ? ".mx-tour .mx-try" : ".mx-tour .mx-primary").click();
    }
    await until("guide moves to log without opening history", () =>
      document.activeElement === logFilter && !networkBoard.querySelector(".mx-evidence"));
    const logQuery = networkBoard.querySelector(".fc-log-search input");
    logQuery.value = "SOUTH birch";
    logQuery.dispatchEvent(new Event("input", { bubbles: true }));
    await until("search activity by network and agent", () =>
      networkBoard.querySelectorAll(".fc-activity-row").length === 1 && tool("View retained conversation"));
    tool("Clear search").click();
    await until("clear log search", () => document.activeElement === logQuery &&
      networkBoard.querySelectorAll(".fc-activity-row").length === 2);
    logFilter.value = "failed";
    logFilter.dispatchEvent(new Event("change", { bubbles: true }));
    await until("failure time distinguished from queue time", () =>
      networkBoard.querySelectorAll(".fc-activity-row").length === 1 &&
      networkBoard.querySelector(".fc-activity-row time").textContent.includes("Queued ·") &&
      networkBoard.querySelector(".fc-activity-row").textContent.includes("Failure time unavailable"));
    logFilter.value = "";
    logFilter.dispatchEvent(new Event("change", { bubbles: true }));
    const trafficHistory = await until("conversation from an incoming activity row", () => tool("View retained conversation"));
    trafficHistory.focus();
    trafficHistory.click();
    const retainedDialog = await until("history checked separately from activity", () => {
      const dialog = networkBoard.querySelector(".mx-evidence");
      return dialog?.textContent.includes("Network · south") && dialog.textContent.includes("Southern report") &&
        dialog.textContent.includes("not a specific message") && dialog;
    });
    tool("Find linked message").click();
    await until("exact incoming message from activity", () =>
      retainedDialog.textContent.includes("Linked message · Message ID: board-inbound") &&
      retainedDialog.textContent.includes("Southern report") && retainedDialog.querySelectorAll("summary").length === 1);
    tool("Back to conversation").click();
    await until("return to exact lookup control", () => document.activeElement === tool("Find linked message"));
    retainedDialog.close();
    await until("focus returns to the activity row", () => document.activeElement === trafficHistory);
    const satellite = await until("federation lattice", () => networkBoard.querySelectorAll(".fc-core-hit")[1]);
    satellite.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    await until("focused network and matched operator", () =>
      networkBoard.querySelector(".fc-frame")?.textContent.includes("FOCUS") &&
      networkBoard.querySelector(".fc-vitals")?.textContent.includes("operator") &&
      networkBoard.querySelector(".fc-scope code")?.textContent === "south");
    tool("Check agent visibility").click();
    await until("saved discovery rule for the selected network", () =>
      networkBoard.querySelector(".fc-visibility")?.textContent.includes("No agents selected.") &&
      networkBoard.querySelector(".fc-visibility code")?.textContent === "south");
    tool("Clear selection").click();
    await until("network overview restored", () => networkBoard.querySelector(".fc-frame")?.textContent.includes("OVERVIEW"));
    tool("List").click();
    const contacts = await until("two same-ID contacts", () => {
      const entries = networkBoard.querySelectorAll(".fc-list-agent");
      return entries.length === 2 && entries;
    });
    contacts[1].click();
    await until("remote address only", () =>
      networkBoard.querySelector(".fc-inspector").textContent.includes("Operator notes stay") &&
      !tool("Message local agent"));
    const networkTour = tool("Network tour");
    networkTour.focus();
    networkTour.click();
    await until("network tour open", () => networkBoard.querySelector(".mx-tour[open] .mx-primary"));
    for (const title of ["Who can find my agents?", "Check the connection", "Who can exchange messages?"]) {
      networkBoard.querySelector(".mx-tour .mx-primary").click();
      await until(title, () => networkBoard.querySelector(".mx-coach h2")?.textContent === title);
    }
    networkBoard.querySelector(".mx-tour .mx-try").click();
    const contactSummary = networkBoard.querySelector(".fc-contacts > summary");
    await until("tour hands focus to contacts", () => document.activeElement === contactSummary);
    contactSummary.click();
    const viewConversation = await until("eligible local contact", () => tool("View conversation"));
    viewConversation.focus();
    viewConversation.click();
    await until("same-ID exchange on south only", () => {
      const dialog = networkBoard.querySelector(".mx-evidence");
      return dialog?.textContent.includes("Network · south") &&
        dialog.querySelectorAll("details").length === 1 && dialog.textContent.includes("Southern report");
    });
    networkBoard.querySelector(".mx-evidence").close();
    await until("return to conversation action", () => document.activeElement === viewConversation);
    contacts[0].click();
    const composeLocal = await until("local note action", () => tool("Message local agent"));
    composeLocal.focus();
    composeLocal.click();
    const draftNote = await until("confirmed local recipient", () =>
      networkBoard.querySelector(".mx-note")?.textContent.includes("Agent ID · Birch") &&
      networkBoard.querySelector(".mx-note textarea"));
    draftNote.value = "Cancel before sending";
    draftNote.dispatchEvent(new Event("input", { bubbles: true }));
    (await until("local note review", () => tool("Review note"))).click();
    await until("local note review is ready", () => tool("Send note"));
    tool("Cancel").click();
    await until("return to selected local contact", () => document.activeElement === composeLocal);
    tool("Received messages").click();
    const inboxSearch = await until("Birch inbox", () => networkBoard.querySelector('.mx-evidence input[type="search"]'));
    inboxSearch.value = "Southern report";
    inboxSearch.dispatchEvent(new Event("input", { bubbles: true }));
    (await until("older network delivery", () => tool("Search older messages"))).click();
    const incoming = await until("retained network message", () => networkBoard.querySelector(".mx-evidence details"));
    incoming.querySelector("summary").click();
    const exchange = tool("View network conversation");
    exchange.focus();
    exchange.click();
    const pairDialog = await until("network exchange from inbox", () => {
      const panel = networkBoard.querySelector('dialog[aria-labelledby="mx-network-history-title"]');
      return panel?.textContent.includes("Southern report") && panel;
    });
    if (pairDialog.querySelectorAll("details").length !== 1 || !pairDialog.textContent.includes("Network · south"))
      throw Error("Unrelated deliveries in network exchange");
    pairDialog.close();
    await until("return to filtered older inbox", () => document.activeElement === exchange &&
      incoming.open && networkBoard.querySelector('.mx-evidence input[type="search"]').value === "Southern report");
    incoming.closest("dialog").close();
    await until("return to local inbox control", () => !networkBoard.querySelector(".mx-evidence"));
    const localContacts = networkBoard.querySelector(".fc-contacts");
    localContacts.open = true;
    tool("Check agent visibility").click();
    (await until("local visibility review shortcut", () => tool("Review connection settings"))).click();
    await until("review the exact local agent from the map", () =>
      document.activeElement === find(".fed-agent-review") &&
      find(".fed-review-identity")?.textContent.includes("Local agent ID · Birch") &&
      find(".fed-review-identity").textContent.includes("Network ID · south") &&
      find(".fed-review-identity").textContent.includes("No unique eligible agent"));
    if (find(".fed-directory .fed-agent-toggle")) throw Error("Substituted another local agent");
    button("Open full directory").click();
    await until("eligible roster restored", () =>
      find(".fed-directory-agent")?.textContent.includes("Research desk"));
    const research = find(".fed-directory-agent [role=switch]");
    research.click();
    const rosterSearch = find(".fed-agent-search input");
    rosterSearch.value = "no matching agent";
    rosterSearch.dispatchEvent(new Event("input", { bubbles: true }));
    const preview = await until("disclose an edit outside the current search", () =>
      find(".fed-visibility-preview input") && find(".fed-visibility-preview"));
    if (!preview.textContent.includes("Network ID · south") ||
        !preview.textContent.includes("Research desk") || button("Save visibility"))
      throw Error("Missing pending discovery impact");
    preview.querySelector("input").click();
    await until("reviewed changes ready to save", () => button("Save visibility"));
    find(".fed-visibility-save-actions button").click();
    await until("discarded visibility edit", () => !find(".fed-visibility-preview"));
    find(".fed-directory-clear").click();
    (await until("restored roster switch", () => find(".fed-directory-agent [role=switch]"))).click();
    (await until("stage a conflicting visibility edit", () => button("Save visibility"))).click();
    (await until("refresh after visibility conflict", () => button("Refresh visibility"))).click();
    await until("compare earlier visibility choices without applying them", () =>
      find(".fed-visibility-preview strong") === document.activeElement &&
      find(".fed-visibility-preview li")?.textContent.includes("Research desk") &&
      !find(".fed-directory-agent [role=switch]").checked && !button("Save visibility"));
    button("Dismiss comparison").click();
    networkBoard.querySelectorAll(".fc-list-agent")[1].click();
    const addressField = await until("remote agent before withdrawal", () =>
      networkBoard.querySelector(".fc-scope code")?.textContent === "south" &&
      networkBoard.querySelector(".fc-inspector input:not(.fc-log-search input)"));
    addressField.focus();
    networkBoard.querySelector(".fc-contacts").open = true;
    const liveConversation = await until("live conversation shortcut", () => tool("View conversation"));
    liveConversation.focus();
    liveConversation.click();
    const historySearch = await until("open history before remote withdrawal", () =>
      networkBoard.querySelector(".mx-evidence")?.textContent.includes("Southern report") &&
      networkBoard.querySelector('.mx-evidence input[type="search"]'));
    historySearch.focus();
    await fetch("/fixture/withdraw-contact");
    await until("retired contact receives focus", () =>
      document.activeElement === networkBoard.querySelector(".fc-inspector [role=status]") &&
      document.activeElement.textContent.includes("no longer listed"), 16000);
    if (networkBoard.querySelector(".fc-inspector input:not(.fc-log-search input), .fc-contacts, .fc-scope, .mx-evidence") ||
        networkBoard.querySelectorAll(".fc-list-agent").length !== 1 || tool("Message local agent"))
      throw Error("Remote withdrawal left a shortcut or switched to the local agent");
    tool("Clear selection").click();
    await until("focus returns to federation search", () =>
      document.activeElement === networkBoard.querySelector(".fc-toolbar input"));
    button("Return to map").click();
    await until("return to domain controls", () =>
      document.activeElement === button("Browse domains"),
    );
    button("Browse domains").click();
    (await until("reopen domain", () => find(".mx-domain-list button"))).click();
    (
      await until(
        "domain map",
        () =>
          find(".mx-domain-scope")?.textContent.includes("review") &&
          find(".mx-search button"),
      )
    ).click();
    await until(
      "domain return",
      () =>
        document.activeElement === button("Browse domains") &&
        find('[data-tour="search"]').value === "Atlas",
    );
    search = find('[data-tour="search"]');
    button("Quick tour").focus();
    button("Quick tour").click();
    (
      await until("sample practice", () =>
        button("Practice with sample data →"),
      )
    ).click();
    const practice = await until("practice map", () =>
      find(".mx-practice canvas"),
    );
    await until(
      "sample pins",
      () => practice.parentElement.querySelector(".mx-pin")?.style.transform,
    );
    button("D04 · Inbox decision").click();
    (
      await until("continue sample", () =>
        find(".mx-practice .mx-primary:not(:disabled)"),
      )
    ).click();
    await until("inspect sample status", () =>
      find(".mx-practice")?.textContent.includes("Rivet filed"),
    );
    async function sampleChoice(label) {
      (await until(label, () => [...document.querySelectorAll(".mx-practice button")]
        .find(el => !el.disabled && el.textContent.trim() === label))).click();
    }
    const sampleText = () => find(".mx-practice")?.textContent || "";
    const blocked = () => find(".mx-practice .mx-primary:disabled");
    await sampleChoice("The decision is correct");
    await until("acceptance is not truth", () => blocked() && sampleText().includes("can’t establish"));
    await sampleChoice("The ledger accepted the record");
    await sampleChoice("Continue");
    await sampleChoice("View source trail");
    await until("both sources", () => sampleText().includes("S1 · First trial") && sampleText().includes("S2 · Retest"));
    await sampleChoice("Continue");
    await sampleChoice("Rivet");
    await until("starter did not finish", () => blocked() && sampleText().includes("completion event"));
    await sampleChoice("Iris");
    await sampleChoice("Continue");
    const cutoff = await until("sample date", () => find('.mx-practice input[type="range"]'));
    function enterSample(field, value) {
      field.value = value;
      field.dispatchEvent(new Event("input", { bubbles: true }));
    }
    enterSample(cutoff, "6");
    await until("T42 assigned before completion", () => blocked() &&
      sampleText().includes("Iris assigns T42 to Mira") && !sampleText().includes("Mira completes T42"));
    enterSample(cutoff, "12");
    await until("separate follow-up", () => sampleText().includes("Mira completes T42"));
    await sampleChoice("Continue");
    const sampleSearch = await until("sample search", () => find('.mx-practice input[type="search"]'));
    const sampleRows = () => document.querySelectorAll(".mx-practice .mx-case-choices button");
    if (sampleRows().length || !blocked()) throw Error("Sample answer exposed before search");
    enterSample(sampleSearch, "Mira");
    await until("two sample messages", () => sampleRows().length === 2);
    sampleRows()[0].click();
    await until("sample selection", () => !blocked());
    enterSample(sampleSearch, "no such trial");
    await until("discard stale sample selection", () => blocked() && sampleText().includes("No matches"));
    enterSample(sampleSearch, " Both Trials ");
    await until("Mira recommendation", () => sampleRows().length === 1 && sampleRows()[0].textContent.includes("M24"));
    sampleRows()[0].click();
    await sampleChoice("Continue");
    await sampleChoice("Find citing memories");
    await until("explicit citation", () => sampleText().includes("D04 · Cited the request"));
    await sampleChoice("Continue");
    await sampleChoice("Register a named agent");
    await until("practice setup boundary", () => sampleText().includes("Opening live setup ends practice"));
    await sampleChoice("Leave practice and open live setup ↗");
    const enroll = await until("live chooser without sample selections", () =>
      document.activeElement.matches(".wizard-modal") && find('[data-setup="enroll"]'));
    enroll.click();
    const identity = await until("blank registration", () =>
      document.activeElement.matches('[aria-labelledby="registration-title"]') && find("#register-name"));
    if (identity.value || find("#register-bio").value || find("#register-provider").value)
      throw Error("Practice choices appeared in live setup");
    enterSample(identity, "Studio notes");
    (await until("registration next", () => button("Next"))).click();
    await until("registration access explanation", () =>
      find(".wizard-body")?.textContent.includes("Registration does not approve access"));
    button("Back").click();
    await until("return to identity", () =>
      document.activeElement.matches('.wizard-step[aria-current="step"]') &&
      find("#register-name")?.value === "Studio notes");
    button("Cancel").click();
    await until("leave registration without losing context", () =>
      document.activeElement === find('[data-tour="connect"]') &&
      search === find('[data-tour="search"]') && search.value === "Atlas" &&
      find("aside blockquote")?.textContent.includes("Original finding"));
    button("Quick tour").click();
    (
      await until("sharing practice", () => button("Practice sharing safely →"))
    ).click();
    const sampleSetting = (label) =>
      [...document.querySelectorAll(".mx-sharing-sample label")]
        .find((el) => el.textContent.trim() === label)
        ?.querySelector("input:not(:disabled)");
    async function choose(label) {
      (await until(label, () => sampleSetting(label))).click();
    }
    async function advance() {
      (
        await until("continue sharing", () =>
          find(".mx-practice .mx-primary:not(:disabled)"),
        )
      ).click();
    }
    (await until("sample local reader", () => button("Iris · Review · N14"))).click();
    await until("profile blocks group write", () =>
      find(".mx-case-note")?.textContent.includes("read-only profile") &&
      find(".mx-practice .mx-primary:disabled"),
    );
    button("Iris · Notes · N27").click();
    await until("write without modify", () => {
      const results = document.querySelectorAll(".mx-practice .mx-topic-actions strong");
      return results[0]?.textContent === "Allowed" && results[1]?.textContent === "Not allowed";
    });
    await advance();
    await choose("Block Sam · Personal · S12");
    (await until("save sample reader limit", () => button("Save reader limits"))).click();
    await until("a reader limit is not a grant", () =>
      document.activeElement === find(".mx-case-note") &&
      find(".mx-case-note").textContent.includes("North still needs to share"),
    );
    await advance();
    await choose("Read all of Finance");
    await choose("Read training budget");
    await until(
      "broader choice still includes payroll",
      () =>
        find(".mx-practice")?.textContent.includes(
          "Payroll: Read through Finance",
        ) && find(".mx-practice .mx-primary:disabled"),
    );
    await choose("Read all of Finance");
    await advance();
    await choose("Offer Copy");
    await choose("Save here");
    await advance();
    await choose("Read");
    await until("still shared by owner", () =>
      find(".mx-practice")?.textContent.includes("South can still read the budget through Training desk"));
    await advance();
    await choose("Share both topics through Training desk");
    await until("only the schedule remains readable", () => {
      const sample = find(".mx-sharing-sample")?.textContent;
      return sample?.includes("Training budget: Off") && sample.includes("Course schedule: Read");
    });
    await advance();
    await until("saved choice can restart copying", () =>
      sampleSetting("Save here")?.checked && find(".mx-case-note")?.textContent.includes("automatically"));
    await choose("Save here");
    (await until("remove saved choice", () => button("Save copy choices"))).click();
    await until("saved copy survives", () =>
      document.activeElement === find(".mx-case-note") &&
      find(".mx-case-note").textContent.includes("existing copy stays"));
    await advance();
    (
      await until("retained copy", () => button("The copy already saved"))
    ).click();
    (await until("finish sharing", () => button("Finish practice"))).click();
    await until(
      "leave sharing practice",
      () =>
        document.activeElement === button("Quick tour") &&
        search.value === "Atlas",
    );
    button("Quick tour").click();
    await until("guided map", () => find(".mx-tour[open] .mx-primary"));
    for (let step = 0; step < 10; step++) {
      const spot = find(".mx-spot").getBoundingClientRect();
      const coach = find(".mx-coach").getBoundingClientRect();
      if (find(".mx-coach").scrollWidth > find(".mx-coach").clientWidth)
        throw Error("Horizontal scrolling in instructions " + step);
      if (!spot.width || !spot.height)
        throw Error(
          "Missing spotlight " +
            JSON.stringify({
              step,
              title: find("#mx-coach-title").textContent,
              spot,
              coach,
              innerWidth,
              innerHeight,
              target: find('[data-tour="connect"]').getBoundingClientRect(),
            }),
        );
      if (
        coach.left < 0 ||
        coach.top < 0 ||
        coach.right > innerWidth ||
        coach.bottom > innerHeight
      )
        throw Error("Clipped instructions " + step);
      if (find("#mx-coach-title").textContent === "Connect an agent") break;
      const current = find("#mx-coach-title").textContent;
      find(".mx-tour .mx-primary").click();
      await until(
        "advance past " + current,
        () => find("#mx-coach-title")?.textContent !== current,
      );
    }
    find(".mx-try").click();
    await until("setup focus", () =>
      document.activeElement.matches(".wizard-modal"),
    );
    find(".setup-choice").click();
    await until("provider choices", () => find(".setup-providers button"));
    button("Close").click();
    await until(
      "focus return",
      () => document.activeElement === find('[data-tour="connect"]'),
    );
    if (
      search !== find('[data-tour="search"]') ||
      search.value !== "Atlas" ||
      !find("aside blockquote").textContent.includes("Original finding")
    )
      throw Error("Selection lost after setup");
    // Simulate denial without ever invoking the computer's camera.
    const media = Object.getOwnPropertyDescriptor(navigator, "mediaDevices");
    Object.defineProperty(navigator, "mediaDevices", {
      configurable: true,
      value: {
        getUserMedia: async () => {
          throw Error("No fixture camera");
        },
      },
    });
    const containing = (text) =>
      [...document.querySelectorAll("button")].find(
        (el) => el.textContent.includes(text) && !el.disabled,
      );
    try {
      find('[data-tour="connect"]').click();
      (
        await until("pair networks", () =>
          containing("Pair independent SAGE networks"),
        )
      ).click();
      (await until("paired network", () => find(".fed-conn-expand"))).click();
      (await until("reader limits", () => find(".fed-readers > summary"))).click();
      (await until("reader walkthrough", () => find(".fed-reader-guide summary"))).click();
      await until("reader guidance", () =>
        find(".fed-reader-guide[open]")?.textContent.includes("Save reader limits"),
      );
      (await until("domain review", () => find(".fed-domain-review > summary"))).click();
      const topic = find(".fed-domain-review input");
      topic.value = "finance";
      topic.dispatchEvent(new Event("input", { bubbles: true }));
      const result = await until("overlapping reader block", () =>
        find(".fed-domain-review .fed-reader-list")?.textContent.includes("Blocked by finance.payroll") &&
        find(".fed-domain-review .fed-reader-list button"),
      );
      result.focus();
      result.click();
      await until("reader focus", () =>
        document.activeElement === find(".fed-readers select") &&
        find(".fed-readers").textContent.includes("Saved: Blocked: finance.payroll"),
      );
      find('.fed-readers [aria-label="Remove block for finance.payroll"]').click();
      await until("broader searches lose the reader block", () => {
        const preview = find(".fed-reader-impact")?.textContent;
        return preview?.includes("finance.payroll") && preview.includes("No local limits will remain");
      });
      find(".fed-domain-review > summary").click();
      await until("compare saved and proposed reader counts", () => {
        const counts = find(".fed-domain-review [role=status]")?.textContent;
        return counts?.includes("Saved: 1 blocked") && counts.includes("After saving: 0 blocked");
      });
      find(".fed-readers .fed-perm-actions button:last-child").click();
      await until("discard reader edits and restore focus", () =>
        !find(".fed-reader-impact") && document.activeElement === find(".fed-readers select"),
      );
      find(".fed-conn-expand").click();
      (await until("another network", () => button("Connect a SAGE"))).click();
      (
        await until("choose guest", () =>
          containing("I have a connection code"),
        )
      ).click();
      (
        await until("request fixture camera", () => button("Scan with camera"))
      ).click();
      await until(
        "camera denial and paste focus",
        () =>
          document.activeElement.matches(".fed-paste") &&
          find("#fed-camera-status")?.textContent.includes(
            "Camera unavailable",
          ),
      );
      find(".fed-scan button").click();
      await until(
        "return to camera choice",
        () => document.activeElement === button("Scan with camera"),
      );
      find(".mx-federation .fed-back").click();
      (
        await until("return to explorer", () => button("Return to map"))
      ).click();
      await until(
        "pairing focus return",
        () => document.activeElement === find('[data-tour="connect"]'),
      );
    } finally {
      if (media) Object.defineProperty(navigator, "mediaDevices", media);
      else delete navigator.mediaDevices;
    }
    find('[data-tour="connect"]').click();
    (
      await until("check activity", () => button("Check agent activity"))
    ).click();
    const activity = await until(
      "choose identity without assuming current author",
      () => find(".mx-check-activity") && find(".mx-channels select"),
    );
    if (activity.value) throw Error("Setup guessed an agent identity");
    activity.value = "Atlas";
    activity.dispatchEvent(new Event("change", { bubbles: true }));
    await until("verify committed activity", () =>
      find(".mx-channel-grid")?.textContent.includes("Original finding"),
    );
    activity.value = "Aster";
    activity.dispatchEvent(new Event("change", { bubbles: true }));
    await until("empty activity baseline", () =>
      find(".mx-contact")?.textContent.includes("No activity recorded"),
    );
    await fetch("/fixture/contact");
    button("Check again").click();
    await until("later activity for Aster", () =>
      find(".mx-contact")?.textContent.includes("New activity recorded"),
    );
    find(".mx-channels .mx-row button").click();
    await until(
      "activity focus return",
      () =>
        !find(".mx-channels") &&
        document.activeElement === find('[data-tour="connect"]'),
    );
    const create = button("New task");
    create.focus();
    create.click();
    const description = await until("task draft", () =>
      find(".mx-create textarea"),
    );
    description.value = "Review fixture";
    description.dispatchEvent(new Event("input", { bubbles: true }));
    (await until("task review", () => button("Review task"))).click();
    (await until("submit fixture task", () => button("Create task"))).click();
    (
      await until("confirmed off-map task", () => button("Open board card"))
    ).click();
    await until("created card", () =>
      find(".mx-create .kanban-card")?.textContent.includes("Review fixture"),
    );
    find(".mx-create").close();
    await until(
      "selection after creating task",
      () =>
        !find(".mx-create") &&
        document.activeElement === create &&
        search.value === "Atlas" &&
        find("aside blockquote")?.textContent.includes("Original finding"),
    );
    const board = button("Task board");
    board.focus();
    board.click();
    const item = await until("created task on board", () =>
      [...document.querySelectorAll(".mx-task-board article")].find((el) =>
        el.textContent.includes("Review fixture"),
      ),
    );
    item.querySelector("button").focus();
    item.querySelector("button").click();
    (await until("board ownership", () => button("Open board card"))).click();
    await until("board task by ID", () =>
      find(".mx-board-card .kanban-card")?.textContent.includes(
        "Review fixture",
      ),
    );
    find(".mx-task-board dialog").close();
    await until(
      "board restored",
      () =>
        !find(".mx-task-board dialog") &&
        document.activeElement === item.querySelector("button"),
    );
    window.dispatchEvent(new Event("offline"));
    await until("offline board hides tasks and offers keyboard recovery", () =>
      find(".mx-task-board [role=alert]")?.textContent.includes("Live updates stopped") &&
      !find(".mx-task-board article") &&
      document.activeElement === button("Refresh board"),
    );
    window.dispatchEvent(new Event("online"));
    (await until("planned tasks", () => button("Planned · 2"))).click();
    (
      await until("arrange tasks", () => button("Arrange 2 visible tasks"))
    ).click();
    (await until("move a card", () => button("Move down"))).click();
    (await until("save order", () => button("Save order"))).click();
    await until("order receipt", () => find(".mx-task-board > p[role=status]"));
    await until(
      "confirmed task order",
      () =>
        find(".mx-task-board")?.textContent.includes(
          "Order saved and verified.",
        ) &&
        find(".mx-task-board article")?.textContent.includes("second-card"),
    );
    button("Edit task").click();
    const edit = await until("verify original", () =>
      find(".mx-edit-task textarea"),
    );
    if (edit.value !== "second-card") throw Error("Wrong original task");
    edit.value = "Revised second card";
    edit.dispatchEvent(new Event("input", { bubbles: true }));
    (
      await until("review planned edit", () => button("Review replacement"))
    ).click();
    (
      await until("create replacement", () => button("Create replacement"))
    ).click();
    (
      await until("committed replacement", () => button("Retire original"))
    ).click();
    await until("replacement linked", () =>
      find(".mx-edit-task h2")?.textContent.includes("Task replaced"),
    );
    find(".mx-edit-task").close();
    await until(
      "revised card",
      () =>
        !find(".mx-edit-task") &&
        find(".mx-task-board article")?.textContent.includes(
          "Revised second card",
        ),
    );
    const revised = find(".mx-task-board article");
    const ownership = [...revised.querySelectorAll("button")].find(el => el.textContent.trim() === "View ownership");
    ownership.focus();
    ownership.click();
    const compare = await until("inspect linked original", () => button("Compare with original"));
    compare.focus();
    compare.click();
    await until("verify both sides of stored edit", () => {
      const cards = document.querySelectorAll(".mx-edit-comparison > div");
      return cards.length === 2 && cards[0].querySelector("p").textContent === "second-card" &&
        cards[0].textContent.includes("Dropped") && cards[1].textContent.includes("Revised second card") &&
        cards[1].textContent.includes("Planned");
    });
    compare.click();
    await until("close comparison in place", () => !find(".mx-edit-comparison") && document.activeElement === compare);
    compare.click();
    (await until("follow stored edit", () => button("Inspect original ownership"))).click();
    await until("original task status history", () =>
      find(".mx-changes")?.textContent.includes("Dropped") &&
      find(".mx-evidence")?.textContent.includes("Memory ID: second-card") &&
      !button("Open board card"));
    button("Back to previous task").click();
    await until("return to replacement edit", () =>
      button("Compare with original") && document.activeElement === button("Compare with original"));
    button("Compare with original").closest("dialog").close();
    await until("return to revised task", () => document.activeElement === ownership);
    (
      await until("review active column", () =>
        button("Review move to Dropped · 2"),
      )
    ).click();
    (
      await until("verified owners", () => button("Move 2 tasks to Dropped"))
    ).click();
    await until("two verified drops", () =>
      find(".mx-drop")?.textContent.includes("2 of 2 verified as Dropped"),
    );
    button("Back to board").click();
    await until(
      "dropped column",
      () => !find(".mx-drop") && button("Dropped · 3"),
    );
    find(".mx-task-board").close();
    await until(
      "board keyboard return",
      () =>
        !find(".mx-task-board") &&
        document.activeElement === board &&
        search.value === "Atlas",
    );
    search.value = "Original";
    search.dispatchEvent(new Event("input", { bubbles: true }));
    await until("new excerpt filter", () => search.value === "Original");
    button("Search library").click();
    (await until("library record", () => button("Inspect"))).click();
    await until("full library text", () =>
      find(".library-full")?.textContent.includes("Original finding"),
    );
    const library = find(".search-page");
    if (library.scrollWidth > library.clientWidth)
      throw Error("Library exceeds the visible width");
    button("View source trail").click();
    await until("source details", () =>
      find(".mx-trail")?.textContent.includes("Fixture reviewer"),
    );
    let trail = find(".mx-trail");
    const cited = button("Read cited request");
    cited.focus();
    cited.click();
    await until("citation unavailable but source still visible", () =>
      document.activeElement.textContent.includes("No message citation is visible") &&
      trail.textContent.includes("Fixture reviewer") &&
      !trail.textContent.includes("Fixture sender") &&
      !trail.textContent.includes("fixture-citation"),
    );
    const accessButton = button("Check local access");
    accessButton.focus();
    accessButton.click();
    const readers = await until("local readers", () =>
      find(".mx-read-preview select"),
    );
    if (document.activeElement !== readers) throw Error("Agent picker lost focus");
    const manager = [...readers.options].find((o) =>
      o.textContent.startsWith("manager ·"),
    );
    if (!manager) throw Error("Missing active manager: " + readers.textContent);
    readers.value = manager.value;
    readers.dispatchEvent(new Event("change", { bubbles: true }));
    await until("no grant to review", () =>
      find(".mx-read-preview")?.textContent.includes("Read not allowed"),
    );
    const levels = [...document.querySelectorAll(".mx-read-preview dd")];
    if (levels[0]?.textContent !== "Internal · Level 1" ||
        levels[1]?.textContent !== "Confidential · Level 2")
      throw Error("Read decision is missing the checked memory and agent levels");
    const actions = find(".mx-read-preview .mx-topic-actions");
    if (!actions?.textContent.includes("On this SAGE · review") ||
        actions.querySelector("strong")?.textContent !== "Allowed" ||
        actions.querySelectorAll("strong")[1]?.textContent !== "Not allowed")
      throw Error("The manager can add to an unowned topic but cannot modify existing records: " + actions?.textContent);
    button("Review profile and groups").click();
    await until("checked manager’s local settings", () => {
      const profile = find(".mx-read-preview .mx-access");
      return profile?.textContent.includes("Manager") &&
        profile.textContent.includes("manager.home") &&
        !profile.querySelector("a");
    });
    button("Hide profile and groups").click();
    const readGuide = find(".mx-read-preview .access-guide summary");
    readGuide.click();
    await until("local and shared access guide", () =>
      find(".mx-read-preview details[open]")?.textContent.includes("What crosses networks?"),
    );
    readGuide.click();
    button("Compare another agent").click();
    const second = await until("second local agent", () =>
      document.querySelectorAll(".mx-read-preview select")[1],
    );
    if (document.activeElement !== second || [...second.options].some(o => o.value === manager.value))
      throw Error("Expected a focused picker for a different agent");
    const peer = [...second.options].find(o => o.value && o.value !== manager.value);
    if (!peer) throw Error("Missing second active agent");
    second.value = peer.value;
    second.dispatchEvent(new Event("change", { bubbles: true }));
    const comparison = await until("compare manager and second agent", () => find(".mx-access-compare table"));
    const ids = [...document.querySelectorAll(".mx-read-preview code")].map(el => el.textContent);
    if (ids[0] !== manager.value || ids[1] !== peer.value ||
        comparison.rows[1].cells[1].textContent !== "Not allowed" ||
        comparison.rows[2].cells[1].textContent !== "Allowed" ||
        comparison.rows[3].cells[1].textContent !== "Not allowed")
      throw Error("The comparison changed the manager’s checked permissions");
    button("Compare profiles and groups").click();
    const settingsTable = await until("compare local agent settings", () => find(".mx-compare-settings table"));
    if (settingsTable.rows[1].cells[1].textContent !== "Manager" ||
        settingsTable.rows[3].cells[1].textContent !== "manager.home" ||
        settingsTable.querySelector("a"))
      throw Error("Incorrect comparison settings");
    button("End comparison").click();
    await until("single manager access restored", () =>
      document.activeElement === button("Compare another agent") && find(".mx-topic-actions"),
    );
    button("Hide local access").click();
    button("Check network sharing").click();
    await until("local topic rule for South", () => {
      const peer = find(".mx-topic-preview .mx-domain-peer");
      return peer?.textContent.includes("Network ID · south") &&
        peer.textContent.includes("Through the topic owner: Research desk") &&
        peer.textContent.includes("Read up to Confidential") &&
        peer.textContent.includes("Removing the topic rule alone") &&
        peer.textContent.replace(/\s+/g, " ").includes("review · Read only");
    });
    find('.mx-topic-preview [aria-label="Review owner sharing with South · south"]').click();
    await until("owner sharing includes other topics and separate rules", () => {
      const scope = find(".mx-owner-review");
      return scope?.textContent.includes("research.private") &&
        scope.textContent.includes("review · Read only") &&
        scope.scrollWidth <= scope.clientWidth;
    });
    button("Return to source trail").click();
    trail = await until("return from owner review", () =>
      document.activeElement === button("Check network sharing") &&
      find(".mx-trail")?.textContent.includes("Fixture reviewer") &&
      find(".mx-trail"),
    );
    button("Check network sharing").click();
    const reviewTopic = await until("review separate topic rule", () =>
      find('.mx-topic-preview [aria-label="Review sharing with South · south"]'),
    );
    reviewTopic.click();
    await until("library topic editor", () =>
      !trail.isConnected &&
      find('#fed-connection-south [aria-label="Allow South to read review"]')?.checked &&
      !find("#fed-connection-south .fed-perm-bulk"),
    );
    button("Return to source trail").click();
    trail = await until("fresh library source after network review", () =>
      document.activeElement === button("Check network sharing") &&
      find(".mx-trail")?.textContent.includes("Fixture reviewer") &&
      find(".mx-trail"),
    );
    button("Search messages for this record").click();
    const reference = await until("full record message match", () =>
      [...trail.querySelectorAll("details")].find((row) =>
        row.textContent.includes("fixture-review-100"),
      ),
    );
    reference.querySelector("summary").click();
    await until(
      "message evidence",
      () =>
        reference.textContent.includes("fixture-review-100") &&
        reference.textContent.includes("Record mentions message ID"),
    );
    button("Back to source trail").click();
    await until(
      "return to verified source",
      () =>
        trail.textContent.includes("Fixture reviewer") &&
        document.activeElement === button("Search messages for this record"),
    );
    const denial = await fetch("/fixture/deny-source", { method: "POST" });
    if (!denial.ok) throw Error("Could not revoke fixture source access");
    window.dispatchEvent(new Event("offline"));
    await until("interrupted source trail hides the reading", () =>
      trail.querySelector('[role="alert"]') &&
      document.activeElement === trail.querySelector("h2") &&
      !trail.textContent.includes("Fixture reviewer") &&
      !trail.querySelector(".mx-trail-grid"),
    );
    window.dispatchEvent(new Event("online"));
    [...trail.querySelectorAll("button")]
      .find((el) => el.textContent.trim() === "Refresh")
      .click();
    await until("denied refresh", () =>
      trail.querySelector('[role="alert"]')?.textContent.includes("Couldn’t verify this source trail"),
    );
    if (
      trail.textContent.includes("Fixture reviewer") ||
      trail.querySelector(".mx-trail-grid")
    )
      throw Error("Stale evidence after access denial");
    trail.close();
    await until("closed trail", () => !find(".mx-trail"));
    const selectAll = await until("select two library records", () =>
      find('[aria-label="Select all loaded results"]'),
    );
    selectAll.click();
    const tagField = () => find('[aria-label="Tag for selected memories"]');
    const field = await until("tag selected records", tagField);
    field.focus();
    field.value = "reviewed";
    field.dispatchEvent(new Event("input", { bubbles: true }));
    (await until("submit tag", () => button("Add tag"))).click();
    const summaryFocused = (text) =>
      document.activeElement.matches(".mx-receipt [role=status]") &&
      document.activeElement.textContent.includes(text);
    await until("focus partial tag result", () => summaryFocused("1 not updated"));
    const retry = await until("review missed tag", () => button("Select 1 missed memory"));
    retry.focus();
    retry.click();
    await until("restore tag on the reordered missed record only", () => {
      const checked = document.querySelectorAll(".memory-card input:checked");
      return document.activeElement === tagField() && tagField()?.value === "reviewed" &&
        checked.length === 1 && checked[0].closest(".memory-card").textContent.includes("Original follow-up");
    });
    button("Add tag").click();
    await until("focus confirmed tag without replay", () =>
      summaryFocused("1 added · 0 already tagged"));
    button("Dismiss tag result").click();
    await until("return to library results", () =>
      document.activeElement === find('[aria-label="Library results"]'));
    const filters = find(".library-toggle");
    if (filters.getAttribute("aria-expanded") === "true") filters.click();
    await until("library filter summary", () =>
      find(".library-applied")?.textContent.includes("Committed"),
    );
    filters.click();
    await until("library controls", () => !find("#library-filters").hidden);
    const lifecycle = find('[aria-label="Filter by memory lifecycle status"]');
    lifecycle.value = "challenged";
    lifecycle.dispatchEvent(new Event("change", { bubbles: true }));
    await until("challenged library record", () =>
      find(".memory-card")?.textContent.includes(
        "Original estimate under review",
      ),
    );
    button("Inspect").click();
    (
      await until("read-only dispute", () => button("View source trail"))
    ).click();
    await until(
      "verified disputed record",
      () =>
        find(".mx-trail .mx-disputed") &&
        find(".mx-full-record")?.textContent.includes(
          "Original estimate under review",
        ),
    );
    button("Search messages for this record").click();
    const filingRequest = await until("recorded citation without an ID mention", () =>
      [...document.querySelectorAll(".mx-trail summary")].find((row) =>
        row.textContent.includes("Filer cited this request"),
      ),
    );
    filingRequest.click();
    await until("exact cited request", () =>
      filingRequest.parentElement.textContent.includes("fixture-review-100") &&
      filingRequest.parentElement.textContent.includes("Project update"),
    );
    find(".mx-trail").close();
    await until("closed dispute", () => !find(".mx-trail"));
    button("Back to map").click();
    await until(
      "map restored",
      () => find('[data-tour="search"]')?.value === "Original",
    );
    const restored = find('[data-tour="search"]');
    restored.value = "Second review";
    restored.dispatchEvent(new Event("input", { bubbles: true }));
    await until("map citation source", () =>
      find("aside blockquote")?.textContent.includes("Second review"),
    );
    const directSearch = button("Find message references");
    directSearch.focus();
    directSearch.click();
    const directHit = await until("citation directly from map", () =>
      [...document.querySelectorAll(".mx-evidence summary")].find((row) =>
        row.textContent.includes("Filer cited this request"),
      ),
    );
    directHit.click();
    if (!directHit.parentElement.textContent.includes("fixture-other-100"))
      throw Error("Map opened the wrong citation");
    directHit.closest("dialog").close();
    await until("map citation focus return", () =>
      document.activeElement === directSearch,
    );
    restored.value = "handoff";
    restored.dispatchEvent(new Event("input", { bubbles: true }));
    await until("task history button", () => button("Task ownership"));
    const auditShortcut = button("Trace audit trail");
    auditShortcut.focus();
    auditShortcut.click();
    const auditDialog = await until("live audit trail", () => find("dialog.mx-audit"));
    await until("audit records and local task history", () => {
      const cutoff = auditDialog.querySelector('input[aria-label="Audit trail cutoff"]');
      return (
        auditDialog.querySelector('[data-kind="record"]')?.textContent.includes("Consensus record") &&
        auditDialog.querySelector('[data-kind="source"]')?.textContent.includes("Budget from South") &&
        auditDialog.querySelectorAll('[data-kind="task-change"]').length === 100 &&
        auditDialog.textContent.includes("Completed by Aster") &&
        auditDialog.textContent.includes("Reopened on the board") &&
        auditDialog.textContent.includes("Reassigned on the board") &&
        auditDialog.textContent.includes("older local task changes") &&
        cutoff && !cutoff.disabled
      );
    });
    const auditCutoff = auditDialog.querySelector('input[aria-label="Audit trail cutoff"]');
    auditCutoff.value = "0";
    auditCutoff.dispatchEvent(new Event("input", { bubbles: true }));
    await until("audit cutoff hides later task events", () =>
      auditDialog.querySelector(".mx-audit-time b")?.textContent.startsWith("Through") &&
      !auditDialog.querySelector(".mx-audit-time b")?.textContent.includes("Time not recorded") &&
      !auditDialog.textContent.includes("Completed by Aster"),
    );
    [...auditDialog.querySelectorAll("button")].find(
      (el) => el.textContent.trim() === "Latest",
    ).click();
    await until("audit latest restores task history", () =>
      auditDialog.textContent.includes("Completed by Aster"),
    );
    const auditContributor = auditDialog.querySelector(
      'select[aria-label="Filter audit trail by contributor"]',
    );
    auditContributor.value = "Aster";
    auditContributor.dispatchEvent(new Event("change", { bubbles: true }));
    await until("audit contributor filter binds exact IDs", () =>
      !auditDialog.querySelector('[data-kind="record"]') &&
      auditDialog.textContent.includes("Completed by Aster"),
    );
    auditDialog.close();
    await until("audit focus return", () => document.activeElement === button("Trace audit trail"));
    button("View source trail").click();
    const trailTask = () =>
      [...document.querySelectorAll(".mx-trail button")].find(
        (el) => el.textContent.trim() === "Task ownership",
      );
    (await until("task source", trailTask)).click();
    await until("history from source", () =>
      find(".mx-trail .mx-changes")?.textContent.includes("Completed by Aster"),
    );
    button("Back to source trail").click();
    await until(
      "returned to task source",
      () => document.activeElement === trailTask(),
    );
    find(".mx-trail .mx-item").click();
    (await until("review copied source", () => button("Review incoming copies"))).click();
    await until("incoming review on the original network", () =>
      find("#fed-connection-south .fed-topic-check input")?.value === "finance" &&
      find("#fed-connection-south .fed-perm-remote")?.textContent.includes("Reviewing finance"));
    button("Return to source trail").click();
    await until("return to the copied source", () =>
      document.activeElement === button("Review incoming copies") &&
      find(".mx-trail")?.textContent.includes("original-budget"));
    button("Back").click();
    await until("return to original task", trailTask);
    find(".mx-trail").close();
    await until("closed task source", () => !find(".mx-trail"));
    button("Task ownership").click();
    const changes = await until("task history", () => find(".mx-changes"));
    const entries = changes.querySelectorAll("li");
    if (
      entries.length !== 100 ||
      !entries[0].textContent.includes("Birch") ||
      !entries[1].textContent.includes("Reopened on the board") ||
      !entries[2].textContent.includes("Completed by Aster")
    )
      throw Error("Task closer or subsequent handoff missing");
    window.dispatchEvent(new Event("offline"));
    await until("offline ownership closes the old history", () =>
      find(".mx-evidence [role=alert]") && !find(".mx-changes") &&
      document.activeElement === find("#mx-evidence-title"),
    );
    window.dispatchEvent(new Event("online"));
    button("Try again").click();
    await until("rechecked ownership", () =>
      find(".mx-changes")?.textContent.includes("Completed by Aster"),
    );
    button("Older changes").click();
    await until("earlier assignments", () =>
      find(".mx-changes")?.querySelectorAll("li").length === 4 &&
      document.activeElement.dataset.event === "change",
    );
    button("Older notices").click();
    await until("independent notice history", () =>
      find(".mx-changes")?.querySelectorAll("li").length === 4 &&
      find(".mx-evidence .mx-notices:not(.mx-changes)")?.querySelectorAll("li").length === 2 &&
      document.activeElement.dataset.event === "notice",
    );
    button("Newer changes").click();
    await until("current changes with earlier notices", () =>
      button("Older changes") && button("Newer notices"),
    );
    button("Newer notices").click();
    await until("current notices", () => button("Older notices"));
    button("Open board card").click();
    const card = await until("exact task card", () =>
      find(".mx-board-card .kanban-card"),
    );
    if (
      !card.textContent.includes("handoff") ||
      !find(".mx-board-card").textContent.includes("Birch")
    )
      throw Error("Expected the reopened task and current assignee");
    button("Change assignment").click();
    const assignee = await until("assignment roster", () =>
      find(".mx-handoff select"),
    );
    assignee.value = "Aster";
    assignee.dispatchEvent(new Event("change", { bubbles: true }));
    (
      await until("assignment review", () => button("Review assignment"))
    ).click();
    (await until("confirm assignment", () => button("Hand off task"))).click();
    await until("recorded assignment", () =>
      find(".mx-handoff")?.textContent.includes("Inbox notice verified"),
    );
    button("Back to card").click();
    await until(
      "returned to card",
      () =>
        !find(".mx-handoff") &&
        find(".mx-board-card").textContent.includes("Assigned to Aster"),
    );
    for (const [target, label, expected] of [
      ["done", "Mark as Done", "Done"],
      ["planned", "Reopen as Planned", "Planned"],
    ]) {
      button("Change status").click();
      const status = await until("review " + target, () =>
        find(".mx-transition select"),
      );
      status.value = target;
      status.dispatchEvent(new Event("change", { bubbles: true }));
      (await until("confirm " + target, () => button(label))).click();
      await until("verified " + target, () =>
        find(".mx-transition")?.textContent.includes("Status verified"),
      );
      button("Back to card").click();
      await until(
        "refreshed " + target,
        () =>
          !find(".mx-transition") &&
          find(".mx-board-card h3")?.textContent === expected,
      );
    }
    if (!find(".mx-board-card").textContent.includes("Unassigned"))
      throw Error("Reopening retained assignment");
    button("Back to ownership").click();
    const history = await until("revalidated history", () =>
      find(".mx-changes"),
    );
    [...history.querySelectorAll("li")]
      .find((li) => li.textContent.includes("Completed by Aster"))
      .querySelector("button")
      .click();
    const taskSearch = await until("closer message search", () =>
      find('.mx-evidence input[type="search"]'),
    );
    taskSearch.value = "Original evaluation";
    taskSearch.dispatchEvent(new Event("input", { bubbles: true }));
    // This fixture creates the local conversation after the completion.
    const sentPeriod = () => find(".mx-evidence label.mx-delivery select");
    function choosePeriod(period) {
      sentPeriod().value = period;
      sentPeriod().dispatchEvent(new Event("change", { bubbles: true }));
    }
    choosePeriod("before");
    await until("empty day before completion", () =>
      document.activeElement === sentPeriod() &&
      sentPeriod()?.value === "before" &&
      find(".mx-evidence")?.textContent.includes("End of this time range.") &&
      !find(".mx-evidence details"),
    );
    choosePeriod("after");
    await until("day after completion keeps the query", () =>
      document.activeElement === sentPeriod() &&
      sentPeriod()?.value === "after" &&
      find('.mx-evidence input[type="search"]')?.value === "Original evaluation",
    );
    (
      await until("older participant messages", () =>
        button("Search older messages"),
      )
    ).click();
    const match = await until("participant-only match", () =>
      find(".mx-evidence details"),
    );
    if (
      !match.textContent.includes("Participant match only") ||
      !match.textContent.includes("fixture-000")
    )
      throw Error("A participant match must not be described as task evidence");
    button("Back to ownership").click();
    (await until("history after messages", () => find(".mx-changes")))
      .closest("dialog")
      .close();
    await until("closed history", () => !find(".mx-changes"));
    button("Search messages").click();
    let lookup = await until("message lookup", () =>
      find('.mx-evidence input[type="search"]'),
    );
    await until("visible totals beyond the first page", () =>
      find(".mx-totals")?.textContent.includes("203 retained"),
    );
    lookup.value = "Original evaluation";
    lookup.dispatchEvent(new Event("input", { bubbles: true }));
    await until(
      "no match on the unfiltered first page",
      () => !find(".mx-evidence details") && button("Search older messages"),
    );
    const delivery = () =>
      find('.mx-evidence select[aria-label="Delivery status"]');
    delivery().value = "completed";
    delivery().dispatchEvent(new Event("change", { bubbles: true }));
    const older = await until("completed match beyond the newest 100", () =>
      find(".mx-evidence details"),
    );
    const status = delivery();
    lookup = find('.mx-evidence input[type="search"]');
    if (document.activeElement !== status || button("Search older messages"))
      throw Error(
        "Expected the first completed page with delivery filter focused",
      );
    if (
      !older.textContent.includes("fixture-000") ||
      !older.textContent.includes("Original evaluation")
    )
      throw Error("Message outside the latest 100 missing");
    older.querySelector("summary").click();
    (
      await until("find citations", () => button("Find citing memories"))
    ).click();
    const filing = await until("older reply citation", () =>
      older.querySelector(".mx-citation button.mx-item"),
    );
    if (!filing.textContent.includes("Cited the reply"))
      throw Error("Wrong cited part");
    filing.click();
    (
      await until(
        "full off-map filing",
        () =>
          older.textContent.includes("Accepted the historical review") &&
          button("Back to citing memories"),
      )
    ).click();
    await until(
      "refreshed citations",
      () =>
        document.activeElement ===
        older.querySelector(".mx-citation button.mx-item"),
    );
    button("Hide citing memories").click();
    const inspect = await until("inspect completion", () =>
      button("Inspect completion"),
    );
    inspect.click();
    await until(
      "off-map completion",
      () =>
        older.textContent.includes("Historical completion metadata") &&
        older.textContent.includes("Birch") &&
        button("Back to message"),
    );
    button("Back to message").click();
    await until(
      "message focus restored",
      () => document.activeElement === inspect,
    );
    button("New note").click();
    const recipient = await until("local inboxes", () =>
      find(".mx-note select"),
    );
    recipient.value = "Birch";
    recipient.dispatchEvent(new Event("change", { bubbles: true }));
    const note = find(".mx-note textarea");
    note.value = "Disposable fixture note";
    note.dispatchEvent(new Event("input", { bubbles: true }));
    (await until("review note", () => button("Review note"))).click();
    (await until("send fixture note", () => button("Send note"))).click();
    await until("queued for Birch", () =>
      find(".mx-note")?.textContent.includes("Pending · Birch"),
    );
    button("Back to messages").click();
    await until(
      "restored filtered message",
      () =>
        !find(".mx-note") &&
        older.open &&
        status.value === "completed" &&
        lookup.value === "Original evaluation",
    );
    older.closest("dialog").close();
    await until("closed messages", () => !find(".mx-evidence"));
    button("Clear filters").click();
    const original = await until("original memory", () =>
      [...document.querySelectorAll(".mx-list button")].find((b) =>
        b.textContent.includes("Original finding"),
      ),
    );
    const timeDisclosure = find(".mx-time-disclosure");
    if (timeDisclosure && !timeDisclosure.open) find(".mx-time-summary")?.click();
    const earlier = find('[aria-label="Previous filing time"]');
    const later = find('[aria-label="Next filing time"]');
    const timeSlider = find('[aria-label="Creation time"]');
    earlier.focus();
    earlier.click();
    await until("step back by one filing time", () =>
      Number(timeSlider.value) === Number(timeSlider.max) - 1 &&
      document.activeElement === earlier && !button("Task board"));
    later.focus();
    later.click();
    await until("return to current filings", () =>
      timeSlider.value === timeSlider.max && document.activeElement === later &&
      later.getAttribute("aria-disabled") === "true" && button("Task board"));
    const firstRow = find(".mx-list button");
    const lastRow = find(".mx-list button:last-child");
    const selected = find('.mx-list [aria-pressed="true"]');
    firstRow.focus();
    firstRow.dispatchEvent(
      new KeyboardEvent("keydown", { key: "End", bubbles: true }),
    );
    if (
      firstRow === lastRow ||
      document.activeElement !== lastRow ||
      find('.mx-list [aria-pressed="true"]') !== selected
    )
      throw Error(
        "List navigation changed the inspected memory or missed the last row",
      );
    original.click();
    if (matchMedia("(max-width: 940px)").matches) {
      await until(
        "stacked list opens details",
        () =>
          document.activeElement === find("aside[aria-label='Memory details']"),
      );
      button("Show in list").click();
      if (document.activeElement !== original)
        throw Error("The inspector did not restore the selected memory");
    }
    (await until("thread", () => button("Follow thread"))).click();
    const review = await until("linked review", () =>
      [...document.querySelectorAll(".mx-strip button")].find((b) =>
        b.textContent.includes("Second review"),
      ),
    );
    review.click();
    await until(
      "reported confidence and distinct backing",
      () =>
        find("aside dl")?.textContent.includes("1 corroborating agent") &&
        find("aside dl")?.textContent.includes("90%"),
    );
    const path = await until("visible path", () => find(".mx-path"));
    if (
      !path.textContent.includes("Supports") ||
      !path.textContent.includes("Original finding")
    )
      throw Error("Wrong link direction");
    path.querySelector("summary").click();
    await until("local contributor name and recorded ID", () =>
      path.textContent.includes("Agent ID · Mira") &&
      find(".mx-thread select")?.textContent.includes("Research reviewer · Mira"));
    const filers = [...path.querySelectorAll(".mx-path-author b")].map(el => el.textContent);
    if (filers.join(",") !== "Atlas,Research reviewer" || !path.querySelector('[aria-label="Check source for step 1 · Atlas"]'))
      throw Error("Missing thread authors or intermediate source review");
    button("Exit thread").click();
    await until("original selection", () =>
      find("aside blockquote")?.textContent.includes("Original finding"),
    );
    // Back to map mounted a fresh snapshot after the library visit.
    const currentCanvas = find(".mx-map canvas");
    button("2D links").click();
    const linked = await until("2D supported record", () =>
      find(".mx-diagram button"),
    );
    if (
      !linked.textContent.includes("Supports") ||
      !linked.textContent.includes("Second review")
    )
      throw Error("Missing 2D record");
    linked.click();
    await until("reverse relationship", () =>
      find(".mx-diagram button")?.textContent.includes("Supported by"),
    );
    button("3D brain").click();
    await until(
      "restored brain",
      () =>
        currentCanvas.isConnected &&
        currentCanvas.clientWidth > 0 &&
        find("aside blockquote")?.textContent.includes("Second review"),
    );
    find(".mx-hours summary").click();
    const hour = await until("dated records", () =>
      find(".mx-bins button:enabled"),
    );
    const count = Number(hour.querySelector("strong").textContent);
    hour.click();
    await until(
      "hour selected",
      () => hour.getAttribute("aria-pressed") === "true",
    );
    if (
      !count ||
      document.querySelectorAll(".mx-list button").length !== count ||
      !find("aside dl").textContent.includes("UTC")
    )
      throw Error("Hour count and visible records differ");
    button("Clear hours").click();
    await until("hour filter removed", () => !find(".mx-hour-picks"));
    await until("live stream", () =>
      find('[data-tour="scope"]').textContent.includes("Live updates on"),
    );
    [...document.querySelectorAll(".mx-list button")]
      .find((b) => b.textContent.includes("Second review"))
      .click();
    await fetch("/fixture/publish");
    await until("live projection", () =>
      find(".mx-list").textContent.includes("Live review arrived"),
    );
    if (
      !currentCanvas.isConnected ||
      !find("aside blockquote").textContent.includes("Second review")
    )
      throw Error("Live update reset selection or camera");
    const feed = find(".mx-live-feed");
    feed.querySelector(".mx-live-toggle").click();
    await until("live activity uses verified memory and event counts", () =>
      ["Memory committed · Cedar", "Block minted · #42", "Proposal submitted", "Memory recall · 2 results", "Message queued"]
        .every(label => feed.textContent.includes(label)) && !feed.textContent.includes("unverified text"));
    const offMapSource = await until("inspect a submission outside the graph", () =>
      feed.querySelector('[aria-label^="Check for source trail"]'));
    offMapSource.focus();
    offMapSource.click();
    await until("off-map submission verified against local ledger", () =>
      find(".mx-trail")?.textContent.includes("Accepted the historical review"));
    find(".mx-trail .mx-actions button:last-child").click();
    await until("back to submission", () => document.activeElement === offMapSource);
    const liveCategory = feed.querySelector('[aria-label="Filter live activity"]');
    function liveFilter(value) {
      liveCategory.value = value;
      liveCategory.dispatchEvent(new Event("change", { bubbles: true }));
    }
    liveFilter("Retrieval");
    const hybridMethod = await until("three retrieval methods", () =>
      feed.querySelectorAll("ol li").length === 3 &&
      [...feed.querySelectorAll(".mx-retrieval button")].find(el => el.textContent.includes("Hybrid search")));
    hybridMethod.click();
    await until("only hybrid retrieval notices", () => feed.querySelectorAll("ol li").length === 1 &&
      feed.querySelector("ol li").textContent.includes("Hybrid search · 3 results"));
    liveFilter("");
    const proposal = await until("live proposal lookup", () =>
      [...feed.querySelectorAll("summary")].find(el => el.textContent === "Check proposal status"));
    proposal.click();
    await until("recorded proposal execution", () =>
      ["Change voting power", "Executed", "#374", "0123456789abcdef0123456789abcdef"]
        .every(text => proposal.parentElement.textContent.includes(text)));
    if (/private proposal reason|private target|private proposer/.test(feed.textContent))
      throw Error("Unnecessary proposal fields in live activity");
    const proposalRoster = proposal.parentElement.querySelector('[aria-label="Check voting power · #376"]');
    proposalRoster.click();
    (await until("compare activation heights", () => find(".nh-changes button"))).click();
    (await until("changed validator list", () => find(".nh-changes summary"))).click();
    await until("power at scheduled height", () =>
      find(".nh-changes li")?.textContent.includes("Voting power · 12 → 21"));
    find(".mx-health header button:last-child").click();
    await until("return to proposal status", () =>
      document.activeElement === proposalRoster && !find(".mx-health"));
    proposal.click();
    const nearSend = feed.querySelector('[aria-label^="Search near this time · Message queued"]');
    nearSend.focus();
    nearSend.click();
    const windowSize = await until("message time window", () => find(".mx-activity-window select"));
    await until("compare candidate messages without opening them", () =>
      [...document.querySelectorAll(".mx-evidence details summary")].some(row =>
        row.textContent.includes("Message ID · fixture-") && row.textContent.includes("notification")));
    windowSize.value = "10";
    windowSize.dispatchEvent(new Event("change", { bubbles: true }));
    await until("narrow the message search", () =>
      find(".mx-activity-window").textContent.includes("Sent within 10 seconds"));
    if (find(".mx-evidence").scrollWidth > find(".mx-evidence").clientWidth + 1)
      throw Error("Message window overflows the dialog");
    find(".mx-evidence").close();
    await until("return to the message notification", () =>
      !find(".mx-evidence") && document.activeElement === nearSend);
    const liveTaskButton = await until("live task notification", () =>
      feed.querySelector('[aria-label^="View ownership"]'),
    );
    liveTaskButton.focus();
    liveTaskButton.click();
    await until("live task history checks the saved completion", () =>
      find(".mx-changes")?.textContent.includes("Completed by Aster"),
    );
    if (!find(".mx-evidence").textContent.includes("Memory ID: handoff"))
      throw Error("Wrong task from live activity");
    find(".mx-evidence").close();
    await until("return to task notification", () =>
      !find(".mx-evidence") && document.activeElement === liveTaskButton,
    );
    const checkPower = await until("scheduled validator change", () =>
      feed.querySelector('[aria-label="Check voting power · #376"]'),
    );
    checkPower.click();
    await until("current validator list matches the scheduled change", () =>
      find(".mx-health")?.textContent.includes("This list covers the scheduled block."),
    );
    find(".nh-validators summary").click();
    await until("voting power from activity", () =>
      find(".nh-validators li")?.textContent.includes("Voting power · 21"),
    );
    find(".mx-health header button:last-child").click();
    await until("return to live change", () =>
      document.activeElement === checkPower && !find(".mx-health"),
    );
    if (!currentCanvas.isConnected || !find("aside blockquote").textContent.includes("Second review"))
      throw Error("Voting power check reset the investigation");
    feed.querySelector(".mx-live-toggle").click();
    await until("live map counts", () => counts()?.includes("4 memories"));
    await until(
      "newly visible memory highlighted",
      () =>
        find(".mx-arrival-label")
          ?.closest("button")
          .textContent.includes("Live review arrived") &&
        document.querySelectorAll(".mx-arrival-label").length === 1,
    );
    button("Dismiss highlights").click();
    await until(
      "highlights cleared",
      () => !find(".mx-arrivals") && !find(".mx-arrival-label"),
    );
    button("Agent connections").click();
    const authoredSource = () =>
      find('.mx-channels [data-source-id="two"]');
    (await until("Mira’s authored source", authoredSource)).click();
    (await until("sharing for authored memory", () =>
      button("Check network sharing"),
    )).click();
    (await until("review South from agent", () =>
      find('.mx-topic-preview [aria-label="Review sharing with South · south"]'),
    )).click();
    await until("scoped rules from agent", () =>
      !find(".mx-channels") &&
      find('#fed-connection-south [aria-label="Allow South to read review"]')?.checked,
    );
    button("Return to source trail").click();
    await until("rechecked Mira source", () =>
      document.activeElement === button("Check network sharing") &&
      find(".mx-trail")?.textContent.includes("Second review"),
    );
    find(".mx-trail").close();
    const picker = await until("agent roster", () =>
      document.activeElement === authoredSource() &&
      find('.mx-channels select'),
    );
    if (picker.value !== "Mira") throw Error("Wrong agent after sharing review");
    await until("authored memories", () =>
      find(".mx-channel-grid")?.textContent.includes("Second review"),
    );
    const network = await until("3D agent view", () =>
      find(".mx-network canvas"),
    );
    button("Map corroborators").click();
    await until("corroborator mode active", () =>
      button("Back to traffic") &&
      find('.mx-network button[aria-label="Inspect agent Atlas"]:not([hidden])'),
    );
    button("Back to traffic").click();
    await until("returned to traffic mode", () =>
      button("Map corroborators") && network.isConnected,
    );
    button("Map corroborators").click();
    const bridge = await until("corroborator on map", () =>
      find(
        '.mx-network button[aria-label="Inspect agent Atlas"]:not([hidden])',
      ),
    );
    if (!network.isConnected) throw Error("Network camera was replaced");
    bridge.click();
    await until(
      "author switch",
      () =>
        picker.value === "Atlas" &&
        find(".mx-channel-grid")?.textContent.includes("Original finding"),
    );
    button("All agents").click();
    const roster = await until("whole visible roster", () =>
      find(".mx-directory"),
    );
    const agents = [...roster.querySelectorAll(".mx-directory-row")];
    if (agents.length !== 4 || !network.isConnected)
      throw Error("Roster or camera lost on overview");
    const sender = agents.find((row) => row.textContent.includes("Aster"));
    if (!sender?.textContent.includes("101 sent"))
      throw Error("Missing traffic in roster");
    sender.click();
    await until("directed channel", () =>
      find(".mx-channel-grid")?.textContent.includes("101 sent · 0 received"),
    );
    await until("visible peer", () =>
      find(
        '.mx-network button[aria-label="Inspect agent Birch"]:not([hidden])',
      ),
    );
    const hide3d = await until("Hide 3D toggle", () => button("Hide 3D"));
    hide3d.click();
    await until("list-only accessible agent mode", () =>
      !find(".mx-network canvas") && button("Show 3D"),
    );
    button("Show 3D").click();
    await until("3D agent network restored", () =>
      find(".mx-network canvas") && button("Hide 3D"),
    );
    const sent = button("Sent messages");
    sent.focus();
    sent.click();
    const historyDialog = () => find(".mx-evidence:not(.mx-channels)");
    await until(
      "sent page for Aster",
      () => historyDialog()?.querySelectorAll("details").length === 100,
    );
    button("Older messages").click();
    await until("original sent message", () =>
      historyDialog()?.textContent.includes("Original evaluation"),
    );
    const retained = historyDialog().querySelector("details");
    retained.querySelector("summary").click();
    if (!retained.open || !retained.textContent.includes("fixture-000"))
      throw Error("Missing original completion");
    performance.clearResourceTimings();
    retention = {
      start: performance.now(),
      retry: Infinity,
      startedHidden: document.hidden,
      hidden: document.hidden,
      offline: navigator.onLine === false,
      visibilityChanges: [],
    };
    const observeVisibility = () => {
      retention.hidden ||= document.hidden;
      retention.visibilityChanges.push(document.hidden ? "hidden" : "visible");
    };
    const observeOffline = () => { retention.offline = true; };
    document.addEventListener("visibilitychange", observeVisibility);
    window.addEventListener("offline", observeOffline);
    const purge = await fetch("/fixture/purge-completed", { method: "POST" });
    if (purge.status !== 204) throw Error("Fixture retention sweep failed");
    await until(
      "retention removes open sent message",
      () =>
        historyDialog()?.querySelector('[role="alert"]') &&
        !retained.isConnected,
      27000,
    );
    if (historyDialog().textContent.includes("Original evaluation"))
      throw Error("Purged message still visible");
    const retryHistory = [...historyDialog().querySelectorAll("button")].find(
      (b) => b.textContent.trim() === "Try again",
    );
    retention.retry = performance.now();
    retryHistory.click();
    await until(
      "same sent cursor after retention",
      () =>
        historyDialog()?.querySelector('small[role="status"]')?.textContent.includes("Older messages") &&
        historyDialog().textContent.includes("No messages remain") &&
        !historyDialog().querySelector("details"),
    );
    document.removeEventListener("visibilitychange", observeVisibility);
    window.removeEventListener("offline", observeOffline);
    const timing = retentionTrace();
    report("Retention: " + timing);
    await new Promise(resolve => setTimeout(resolve, 50));
    retention = null;
    historyDialog().close();
    await until(
      "return to sender",
      () => document.activeElement === sent && picker.value === "Aster",
    );
    picker.value = "Birch";
    picker.dispatchEvent(new Event("change", { bubbles: true }));
    await until("recipient selected", () =>
      find(".mx-agent-id")?.textContent.includes("Birch"),
    );
    button("Received messages").click();
    await until(
      "note visible in recipient history",
      () =>
        historyDialog()?.textContent.includes("Disposable fixture note") &&
        historyDialog()?.textContent.includes("Local operator note"),
    );
    historyDialog().close();
    await until(
      "recipient restored",
      () => !historyDialog() && picker.value === "Birch",
    );
    button("Search conversation").click();
    await until("exact local pair", () =>
      find(".mx-evidence:not(.mx-channels) details")?.textContent.includes(
        "Project update",
      ),
    );
    historyDialog().close();
    await until("conversation closed", () => !historyDialog());
    find(".mx-channels .mx-row button").click();
    await until("back to display controls", () => !find(".mx-channels"));
    find('[aria-label="Large text"]').click();
    find('[aria-label="Switch to light theme"]').click();
    menu?.click();
    const help = find('[aria-label^="Help -"]');
    if (!menu) help.focus();
    help.click();
    const guide = await until("Explorer guide", () =>
      find(".help-overlay[open]"),
    );
    if (
      guide.querySelector("h3").textContent !== "Trace a memory" ||
      getComputedStyle(guide.querySelector(".guide-section-content"))
        .fontSize !== "17px"
    )
      throw Error("Wrong guide topic or text size");
    const topics = guide.querySelector(".guide-picker");
    if (topics.clientWidth) {
      topics.value = "pipeline";
      topics.dispatchEvent(new Event("change", { bubbles: true }));
    } else {
      button("Pass work between tools").click();
    }
    await until(
      "handoff guide",
      () =>
        guide.querySelector("h3")?.textContent === "Pass work between tools",
    );
    guide.querySelector('[aria-label="Close guide"]').click();
    await until(
      "guide focus return",
      () => !guide.isConnected && document.activeElement === (menu || help),
    );
    find(".mx-options-toggle").click();
    const palette = await until("save map colors", () =>
      find('.mx-options [aria-label="Memory colors"]'),
    );
    palette.value = "domain";
    palette.dispatchEvent(new Event("change", { bubbles: true }));
    const filter = find('[data-tour="search"]');
    filter.value = "Original finding";
    filter.dispatchEvent(new Event("input", { bubbles: true }));
    await until(
      "filtered before reload",
      () =>
        document.querySelectorAll(".mx-list button").length === 1 &&
        find(".mx-domain-key li") &&
        find(".zoom-large"),
    );
    sessionStorage.setItem("check-display-reload", "1");
    location.reload();
  } catch (error) {
    report("FAIL: " + error.message);
  }
})();
