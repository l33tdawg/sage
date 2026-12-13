import { expect } from "@playwright/test";
import { openMap } from "./explorer-live-flow.mjs";

// Compare the embedded dashboard against the isolated consensus process,
// not a second read of the dashboard's projection.
export async function exerciseHealth(node) {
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
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
  console.log(
    "Verified validator identity and power, chain height and fingerprint, peers, pending transactions and hash runtime",
  );
}
