import assert from "node:assert/strict";
import { expect } from "@playwright/test";
import { api, checkAbsent, connect, file, openMap, verifyCopy } from "./explorer-live-flow.mjs";

// Both senders deliberately have the same display name and topic.
export async function exerciseSources(a, b, c, binary, restart) {
  const domain = a.domain;
  await connect(a, b);
  await connect(c, b);
  const receiver = await api(b, "fedConnections");
  const peers = receiver.connections.filter(p => p.status === "active");
  assert.equal(peers.length, 2);
  assert.equal(new Set(peers.map(p => p.remote_chain_id)).size, 2);
  assert.ok(peers.every(p => p.peer_name === "explorer-a"));
  const first = await file(binary, a, "The courtyard garden uses rainwater collected from the library roof");
  const second = await file(binary, c, "The ceramics workshop moved its winter exhibition to the atrium");
  assert.notEqual(first.chain_id, second.chain_id);
  for (const [source, record] of [[a, first], [c, second]]) {
    const id = receiver.local_chain_id;
    const grants = await api(source, "fedPermissionsGet", id, false);
    await api(source, "fedPermissionsSet", id,
      [{ domain, read: true, copy: true }], grants.sharing_version);
    const choices = await api(b, "fedSyncGet", record.chain_id);
    await api(b, "fedSyncSet", record.chain_id, [domain], choices.subscription_version);
    await verifyCopy(b, record);
  }

  async function inspect(stopped) {
    await openMap(b);
    const page = b.page;
    await expect(page.locator('[data-tour="scope"]')).not.toContainText("Cached map", { timeout: 20000 });
    await page.getByRole("button", { name: "Browse domains" }).click();
    const dialog = page.locator(".mx-domains");
    await dialog.getByLabel("Filter domains").fill(domain);
    await dialog.getByRole("button", { name: "Check sharing" }).click();
    const local = dialog.locator(".mx-domain-list button").filter({ hasText: domain });
    const incoming = dialog.getByRole("region", { name: "What other networks offer you" });
    for (const record of [first, second]) {
      const count = stopped && record === second ? 2 : 1;
      const choice = stopped && record === first ? "not selected" : "selected";
      const id = " · Network ID · " + record.chain_id;
      await expect(local).toContainText("Includes copies from explorer-a · " + count + id);
      await expect(incoming).toContainText("Read and copy · Save here " + choice + id);
    }
    await expect(local).toContainText((stopped ? 3 : 2) + " on node");
    console.log("Verified both sources and choices", stopped ? "after stopping one" : "before edit");
  }
  await inspect(false);
  const page = b.page;
  await page.getByRole("button", { name: "Review sharing with explorer-a · " + first.chain_id, exact: true }).click();
  const panel = page.locator('[id="fed-connection-' + first.chain_id + '"]');
  await panel.getByRole("button", { name: "Review incoming access" }).click();
  await panel.getByRole("checkbox", { name: "Save synchronized copies of " + domain + " on this computer" }).uncheck();
  await panel.getByRole("button", { name: "Save copy choices" }).first().click();
  await expect.poll(async () => (await api(b, "fedSyncGet", first.chain_id)).subscribe_domains).toEqual([]);
  assert.deepEqual((await api(b, "fedSyncGet", second.chain_id)).subscribe_domains, [domain]);
  await restart(b);
  const held = await file(binary, a, "The observatory will close for mirror calibration on Thursday");
  const arriving = await file(binary, c, "The marine survey logged six dolphins near the lighthouse");
  await verifyCopy(b, arriving);
  await checkAbsent(b, held);
  await verifyCopy(b, first);
  await verifyCopy(b, second);
  await inspect(true);
  // Check the records themselves, not only the counts beside the topic.
  for (const record of [first, second, arriving]) {
    await openMap(b);
    await b.page.locator(".mx-list").getByText(record.record.content).click();
    await b.page.getByRole("button", { name: "View source trail" }).click();
    const origin = b.page.getByRole("region", { name: "Copy origin" });
    await expect(origin).toContainText(record.chain_id);
    await expect(origin).toContainText(record.record.id);
    const review = origin.getByRole("button", { name: "Review incoming copies" });
    await review.click();
    const network = b.page.locator('[id="fed-connection-' + record.chain_id + '"]');
    await expect(network.getByRole("tab", { name: /What I receive/ })).toHaveAttribute("aria-selected", "true");
    await expect(network.getByLabel("Exact topic name")).toHaveValue(domain);
    await expect(network.locator(".fed-topic-check")).toContainText(
      record === first ? "Save here: Not selected" : "Save here: Selected through " + domain,
    );
    await b.page.getByRole("button", { name: "Return to source trail" }).click();
    await expect(review).toBeFocused();
  }
  console.log("PASS: independent copy choices and retained origins across three nodes");
}
