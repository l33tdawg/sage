import { expect } from "@playwright/test";
import { randomBytes } from "node:crypto";
import { execFileSync } from "node:child_process";
import { join } from "node:path";
import { api, openMap } from "./explorer-live-flow.mjs";

export async function unlock(node) {
  const auth = await api(node, "checkAuth");
  expect(auth.auth_required).toBe(true);
  expect(auth.authenticated).toBe(false);
  expect((await api(node, "login", node.env.SAGE_PASSPHRASE)).ok).toBe(true);
  expect((await api(node, "fetchLedgerStatus")).enabled).toBe(true);
}

async function enableEncryption(node) {
  await openMap(node);
  node.env.SAGE_PASSPHRASE = randomBytes(32).toString("hex");
  const enabled = await node.page.evaluate(async (password) => {
    const { enableLedger } = await import("/ui/js/api.js");
    return (await enableLedger(password)).ok;
  }, node.env.SAGE_PASSPHRASE);
  expect(enabled).toBe(true);
}

export async function exerciseLock(node, restart) {
  await enableEncryption(node);
  const page = node.page;
  await page.reload({ waitUntil: "domcontentloaded" });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const search = page.getByRole("searchbox");
  const passphrase = page.getByLabel("Vault passphrase", { exact: true });
  const enter = async () => {
    await expect(passphrase).toBeFocused();
    await expect(page.locator(".memory-explorer")).toHaveCount(0);
    await passphrase.fill(node.env.SAGE_PASSPHRASE);
    await passphrase.press("Enter");
    await expect(search).toHaveValue("");
    await expect(button("Large text")).toHaveAttribute("aria-pressed", "true");
    await expect(button("Switch to dark theme")).toBeVisible();
    await expect(button("Lock CEREBRUM")).toBeVisible();
  };
  await button("Large text").click();
  await button("Switch to light theme").click();
  await search.fill("temporary search");
  await button("Lock CEREBRUM").press("Enter");
  await enter();
  await search.fill("another search");
  await restart(node, undefined, { keepPage: true });
  await page.reload({ waitUntil: "domcontentloaded" });
  await enter();
  console.log(
    "PASS: keyboard lock, unlock and display preferences across daemon restart",
  );
}

export async function exerciseEncryptedTags(node, restart, seed) {
  await enableEncryption(node);
  await seed();
  const list = async () =>
    (
      await api(node, "fetchMemories", {
        status: "committed",
        domain: "survey",
      })
    ).memories ?? [];
  await expect
    .poll(async () => (await list()).length, { timeout: 60000 })
    .toBe(3);
  const records = await list();
  const [first, missed, last] = records.map((m) => m.memory_id);
  expect(missed).toMatch(/^[a-zA-Z0-9-]+$/);
  const tag = "review";
  await api(node, "bulkUpdateMemories", [first], { addTags: [tag] });
  const read = async (id) => (await api(node, "fetchMemoryTags", id)).tags;
  const sql = (statement) =>
    execFileSync(
      "sqlite3",
      ["-cmd", ".timeout 5000", join(node.home, "data/sage.db"), statement],
      { encoding: "utf8" },
    ).trim();
  // Fail just one real transaction in the disposable projection. No dashboard
  // requests or receipts are mocked.
  sql(`CREATE TRIGGER reject_one_tag BEFORE INSERT ON memory_tags
    WHEN NEW.memory_id = '${missed}' AND NEW.tag = 'review'
    BEGIN SELECT RAISE(ABORT, 'test interruption'); END;`);
  const page = node.page;
  await openMap(node);
  await page.getByRole("searchbox").fill("eridia");
  await page.getByRole("button", { name: "Search library" }).click();
  await expect(page.locator(".memory-card")).toHaveCount(3);
  await page.getByLabel("Select all loaded results").check();
  const field = page.getByLabel("Tag for selected memories");
  await field.fill(tag);
  await field.press("Enter");
  await expect(page.locator(".mx-receipt")).toContainText(
    "1 added · 1 already tagged · 1 not updated",
  );
  await expect(
    page.locator(".memory-card").filter({ hasText: "Tag not updated" }),
  ).toContainText(records[1].content);
  sql("DROP TRIGGER reject_one_tag");
  await page
    .getByRole("button", { name: "Select 1 missed memory" })
    .press("Enter");
  await expect(field).toBeFocused();
  await expect(field).toHaveValue(tag);
  await restart(node);
  await unlock(node);
  for (const id of [first, last]) expect(await read(id)).toContain(tag);
  expect(await read(missed)).not.toContain(tag);
  await openMap(node);
  await node.page.getByRole("button", { name: "Search library" }).click();
  await expect(
    node.page.getByLabel("Select all loaded results"),
  ).not.toBeChecked();
  await expect(node.page.locator(".library-selection")).toHaveCount(0);
  await expect(node.page.locator(".mx-receipt")).toHaveCount(0);
  console.log("Verified encrypted partial tag persistence without replay");
}
