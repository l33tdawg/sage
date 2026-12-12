import { chromium, expect } from "@playwright/test";

const [, , url, direction, agent, other, chain] = process.argv;
const browser = await chromium.launch();
const page = await browser.newPage();
page.setDefaultTimeout(5000);
const errors = [];
page.on("pageerror", (error) => errors.push(error.message));
const button = (name) => page.getByRole("button", { name, exact: true });
try {
  await page.addInitScript(() =>
    localStorage.setItem("sage-help-dismissed", "1"),
  );
  await page.goto(url, { waitUntil: "domcontentloaded" });
  await button("Agent connections").click();
  await page.getByLabel("Inspect agent", { exact: true }).selectOption(agent);
  await button(
    direction === "sent" ? "Sent messages" : "Received messages",
  ).click();
  const dialog = page.locator(".mx-evidence:not(.mx-channels)");
  const search = dialog.getByRole("searchbox");
  const rows = dialog.locator("summary");
  await expect(rows).toHaveCount(2);
  await search.fill("completed exactly once after restart");
  await expect(rows).toHaveCount(1);
  await expect(rows).toContainText(
    (direction === "sent" ? "Sent to chain " : "Received from chain ") + chain,
  );
  await expect(rows).toContainText(other);
  await expect(rows).not.toContainText("local namesake");
  await rows.press("Enter");
  await expect(dialog).toContainText("survive transport restart exactly once");
  await expect(dialog.getByText("Inspect completion")).toHaveCount(0);
  await dialog.getByRole("button", { name: "Close", exact: true }).click();
  await button("Search conversation").click();
  await expect(rows).toHaveCount(1);
  await expect(rows).toContainText("local namesake");
  await rows.press("Enter");
  await expect(dialog).toContainText("local discussion");
  await expect(dialog).not.toContainText("survive transport restart");
  expect(errors).toEqual([]);
  console.log("PASS: retained history");
} catch (error) {
  console.error(errors, (await page.locator("body").innerText()).slice(-900));
  throw error;
} finally {
  await browser.close();
}
