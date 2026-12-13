// The Swift harness relays only observed checkpoints to the Go quorum test.
(async () => {
  const report = text => window.webkit.messageHandlers.result.postMessage(text);
  async function until(label, read) {
    const deadline = performance.now() + 20000;
    while (performance.now() < deadline) {
      const found = read();
      if (found) return found;
      await new Promise(resolve => setTimeout(resolve, 50));
    }
    throw Error(label + " · " + document.visibilityState);
  }
  const find = selector => document.querySelector(selector);
  const summary = text => [...document.querySelectorAll(".mx-live-feed summary")]
    .find(el => el.textContent === text);
  try {
    (await until("live dashboard", () => find('.mx-live-toggle[aria-label="Live activity"]'))).click();
    const filter = find(".mx-live-feed select");
    function select(value) {
      filter.value = value;
      filter.dispatchEvent(new Event("change", { bubbles: true }));
    }
    select("Governance");
    report("ready");
    const notice = await until("proposal", () => summary("Proposal submitted · Check proposal status"));
    notice.click();
    const record = notice.parentElement;
    await until("open removal", () => record.textContent.includes("Remove a validator") &&
      record.textContent.includes("Open for voting"));
    report("voting " + record.querySelector("code").textContent);
    await until("votes", () => [...document.querySelectorAll(".mx-live-feed summary")]
      .filter(el => el.textContent === "Proposal vote recorded · Check proposal status").length === 2);
    await until("scheduled change", () => find('.mx-live-feed [aria-label^="Check voting power"]'));
    record.querySelector("button").click();
    const check = await until("executed proposal", () =>
      record.textContent.includes("Executed") && record.querySelector('[aria-label^="Check voting power"]'));
    const height = check.getAttribute("aria-label").split("#")[1];
    select("");
    await until("activation", () => summary("Block details · #" + height));
    check.click();
    const compare = await until("comparison", () => find(".nh-changes button"));
    if (!compare.textContent.includes("#" + (BigInt(height) - 1n) + " and #" + height))
      throw Error("Unexpected comparison heights");
    compare.click();
    (await until("changes", () => find(".nh-changes summary"))).click();
    const rows = document.querySelectorAll(".nh-changes li");
    if (rows.length !== 1 || !rows[0].textContent.includes("Removed · 10 → Not listed"))
      throw Error("Unexpected validator change");
    const removed = rows[0].querySelector("code").textContent;
    const panel = find(".mx-health");
    if (panel.scrollWidth > panel.clientWidth + 1) throw Error("Clipped validator comparison");
    panel.querySelector("header button:last-child").click();
    await until("return to proposal", () => document.activeElement === check && !find(".mx-health"));
    report("verified " + height + " " + removed);
  } catch (error) {
    report("FAIL: " + error.message);
  }
})();
