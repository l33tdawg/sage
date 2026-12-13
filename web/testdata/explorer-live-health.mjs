import { expect } from "@playwright/test";
import { openMap } from "./explorer-live-flow.mjs";

// Compare the embedded dashboard against the isolated consensus process,
// not a second read of the dashboard's projection.
export async function exerciseHealth(node, restart) {
  const { page, rpc } = node;
  async function read(path) {
    const response = await fetch(rpc + path, {
      signal: AbortSignal.timeout(3000),
    });
    if (!response.ok) throw Error("Consensus read unavailable");
    return (await response.json()).result;
  }
  await openMap(node);
  const trigger = page.getByRole("button", {
    name: "Node health",
    exact: true,
  });
  await trigger.press("Enter");
  const panel = page.locator("dialog.mx-health");
  const metric = (name) =>
    panel
      .locator("dt")
      .filter({ hasText: new RegExp("^" + name + "$") })
      .locator("+dd");
  await expect(panel.getByRole("status")).toHaveText("Node healthy", {
    timeout: 15000,
  });
  await panel.getByText("Inspect validators").press("Enter");
  const height = await metric("Validator set height").innerText();
  expect(height).toMatch(/^[1-9]\d*$/);
  const set = await read("/validators?height=" + height);
  expect(set.block_height).toBe(height);
  expect(set.validators).toHaveLength(1);
  const validator = set.validators[0];
  const id = Buffer.from(validator.pub_key.value, "base64").toString("hex");
  await expect(panel.locator(".nh-validators code")).toHaveText(id);
  await expect(metric("Total voting power")).toHaveText(validator.voting_power);
  await expect(metric("Validators")).toHaveText("1");
  // Ask for a different set than the default live one. A server ignoring the
  // height would appear correct if we checked only the public key or power.
  const previous = String(BigInt(height) - 1n);
  const historical = await read("/validators?height=" + previous);
  const snapshot = await page.evaluate(async at => {
    const response = await fetch("/v1/dashboard/chain/validators?height=" + at, { cache: "no-store" });
    return response.json();
  }, previous);
  expect(historical.block_height).toBe(previous);
  expect(snapshot.block_height).toBe(previous);
  expect(snapshot.validators.map(v => [v.agent_id, v.voting_power])).toEqual(
    historical.validators.map(v => [Buffer.from(v.pub_key.value, "base64").toString("hex"), v.voting_power]),
  );
  console.log("Verified historical validator identities and power at #" + previous);
  // During startup a final block can land between polls. Match one
  // complete reading rather than mixing a height and hash from two blocks.
  await expect
    .poll(
      async () => {
        const { sync_info } = await read("/status");
        const height = await metric("Block height").innerText();
        const hash = await metric("State fingerprint").textContent();
        return (
          !!sync_info.latest_app_hash &&
          height === Number(sync_info.latest_block_height).toLocaleString() &&
          hash.endsWith(sync_info.latest_app_hash)
        );
      },
      {
        timeout: 12000,
        message: "Match committed height and state fingerprint",
      },
    )
    .toBe(true);
  const status = await read("/status");
  await expect(panel.locator(".nh-summary")).toContainText(
    status.node_info.network,
  );
  await expect(metric("Sync state")).toHaveText(
    status.sync_info.catching_up ? "Catching up" : "In sync",
  );
  await expect(metric("Connected peers")).toHaveText(
    (await read("/net_info")).n_peers,
  );
  await expect(metric("Pending transactions")).toHaveText(
    (await read("/num_unconfirmed_txs")).n_txs,
  );
  await expect(metric("App protocol")).toHaveText(
    "v" + (await read("/abci_info")).response.app_version,
  );
  await expect(metric("Provider")).toHaveText("Hash");
  await expect(metric("Runtime")).toHaveText("Online");
  await expect(metric("Dimensions")).toHaveText("64");
  await expect(panel).toContainText("Keyword only");
  await panel.getByText("Recall defaults", { exact: true }).press("Enter");
  const results = panel.getByLabel("Results per query");
  const floor = panel.getByLabel("Minimum confidence");
  await expect(results).toHaveValue("5");
  await expect(floor).toHaveValue("70");
  const other = await page.context().browser().newPage();
  await other.addInitScript(() =>
    localStorage.setItem("sage-help-dismissed", "1"),
  );
  await other.goto(node.origin + "/ui/#/settings", {
    waitUntil: "domcontentloaded",
  });
  await other.locator(".settings-tab").filter({ hasText: "Recall" }).click();
  const otherEditor = other.locator(".recall-editor");
  await expect(otherEditor.getByLabel("Results per query")).toHaveValue("5");
  await otherEditor.getByLabel("Results per query").fill("12");
  await page.bringToFront();
  await results.fill("8");
  await floor.fill("60");
  await panel.getByText("Save recall defaults").press("Enter");
  await expect(panel).toContainText("Saved and verified.");
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
  await other.bringToFront();
  await otherEditor.getByText("Save recall defaults").click();
  await expect(otherEditor).toContainText("changed elsewhere");
  await otherEditor.getByText("Reload recall defaults").click();
  await expect(otherEditor.getByLabel("Results per query")).toHaveValue("8");
  await expect(otherEditor.getByLabel("Minimum confidence")).toHaveValue("60");
  await other.close();
  await restart(node);
  await openMap(node);
  await node.page
    .getByRole("button", { name: "Node health", exact: true })
    .click();
  const reopened = node.page.locator("dialog.mx-health");
  await reopened.getByText("Recall defaults", { exact: true }).click();
  await expect(reopened.getByLabel("Results per query")).toHaveValue("8");
  await expect(reopened.getByLabel("Minimum confidence")).toHaveValue("60");
  const requests = [];
  node.page.on("request", (req) => {
    if (req.method() === "POST" && /\/cleanup(\/run)?$/.test(req.url()))
      requests.push(req.postDataJSON());
  });
  await reopened.getByText("Memory cleanup", { exact: true }).press("Enter");
  const review = reopened.locator(".nh-cleanup");
  await expect(review).toContainText("Automatic cleanup: Off");
  await review.getByText("Preview cleanup").press("Enter");
  await expect(review.locator(".cleanup-preview")).toContainText(
    "0 eligible out of",
  );
  await expect(review.locator(".cleanup-preview li")).toHaveCount(3);
  await review.getByText("Open Maintenance").click();
  const maintenance = node.page.locator(".cleanup-section");
  await expect(
    maintenance.getByLabel("Enable automatic memory cleanup"),
  ).not.toBeChecked();
  await maintenance.getByText("Preview cleanup").click();
  await expect(maintenance.locator(".cleanup-preview")).toContainText(
    "0 eligible out of",
  );
  await expect(maintenance.getByText("Clean Synaptic Ledger…")).toBeDisabled();
  expect(requests.map((body) => body.dry_run)).toEqual([true, true]);
  console.log("Verified read-only cleanup scans from Explorer and Maintenance");
  console.log("Verified recall defaults after restart");
  console.log(
    "Verified validator identity and power, chain height and fingerprint, peers, pending transactions and hash runtime",
  );
}
