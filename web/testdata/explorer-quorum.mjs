// Invoked only by TestDashboardBlocksQuorumRestart. Stdout carries checkpoints.
import { chromium, expect } from "@playwright/test";

const [origin] = process.argv.slice(2);
if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(origin))
  throw Error("Expected an isolated loopback dashboard");

const browser = await chromium.launch();
try {
  const page = await browser.newPage();
  page.setDefaultTimeout(20000);
  await page.addInitScript(() => localStorage.setItem("sage-help-dismissed", "1"));
  await page.goto(origin + "/ui/#/explore", { waitUntil: "domcontentloaded" });
  const feed = page.locator(".mx-live-feed");
  await feed.getByRole("button", { name: "Live activity", exact: true }).click();
  await feed.getByLabel("Filter live activity").selectOption("Governance");
  console.log("ready");

  const summary = feed.getByText("Proposal submitted · Check proposal status");
  await summary.press("Enter");
  const record = summary.locator("..");
  await expect(record).toContainText("Open for voting");
  await expect(record).toContainText("Remove a validator");
  const proposal = await record.locator("code").innerText();
  await feed.getByRole("button", { name: "Pause display" }).click();
  await expect(record).toContainText("Automatic checks paused");
  console.log("voting " + proposal);
  await feed.locator("#mx-live-pending").waitFor();
  await expect(record).toContainText("Open for voting");
  await feed.getByRole("button", { name: "Resume display" }).click();

  await expect(feed.getByText("Proposal vote recorded · Check proposal status")).toHaveCount(2, { timeout: 20000 });
  const blockCheck = feed.locator("li > span > button").filter({ hasText: "Check voting power" });
  await blockCheck.waitFor({ timeout: 30000 });
  await expect(record).toContainText("Executed", { timeout: 15000 });
  const check = record.getByRole("button", { name: /Check voting power/ });
  const label = await check.getAttribute("aria-label");
  await expect(blockCheck).toHaveAttribute("aria-label", label);
  const height = BigInt(label.split("#")[1]);
  await feed.getByLabel("Filter live activity").selectOption("");
  await feed.getByText("Block details · #" + height, { exact: true }).waitFor();
  await check.press("Enter");
  const panel = page.locator("dialog.mx-health");
  const compare = panel.getByRole("button", { name: "Compare voting power · #" + (height - 1n) + " and #" + height });
  await compare.press("Enter");
  await panel.getByText("Inspect changes").press("Enter");
  const changes = panel.locator(".nh-changes li");
  await expect(changes).toHaveCount(1);
  const removed = await changes.locator("code").innerText();
  await expect(changes).toContainText("Removed · 10 → Not listed");
  await page.keyboard.press("Escape");
  await expect(check).toBeFocused();
  console.log("verified " + height + " " + removed);
} finally {
  await browser.close();
}
