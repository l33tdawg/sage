import { chromium, expect } from "@playwright/test";

const [, , url, direction, agent, other, chain, stage] = process.argv;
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
  await button("Federated networks").click();
  const explore = page.locator("summary").filter({ hasText: "Explore agents" });
  if (stage === "reconnected") {
    await explore.waitFor();
    const board = page.locator(".fed-connectome");
    if (!(await board.isVisible())) await explore.press("Enter");
    await board.getByRole("button", { name: "List", exact: true }).click();
    const log = board.locator(".fc-activity");
    for (const state of ["received", "delivered"]) {
      await log.getByLabel("Filter message log").selectOption(state);
      const shortcut = log.getByRole("button", { name: /View retained conversation/ });
      await expect(shortcut).toHaveCount(1);
      await shortcut.press("Enter");
      const thread = board.getByRole("dialog", {name:"Network conversation"});
      await expect(thread).toContainText("Local agent · " + agent);
      await expect(thread).toContainText("Remote agent · " + other);
      await expect(thread).toContainText("Network · " + chain);
      await expect(thread).toContainText("not a specific message");
      await button("Find linked message").press("Enter");
      const reply = (direction === "sent") === (state === "received");
      await expect(thread).toContainText(reply ? "Linked reply · Message ID:" : "Linked message · Message ID:");
      await expect(thread).toContainText(reply
        ? state === "received" ? "Incoming reply to an outgoing message." : "Outgoing reply to an incoming message."
        : state === "received" ? "Incoming message." : "Outgoing message.");
      await expect(thread.locator("summary")).toHaveCount(1);
      await thread.locator("summary").press("Enter");
      await expect(thread).toContainText("completed exactly once after restart");
      await expect(thread).not.toContainText("local discussion");
      await button("Back to conversation").press("Enter");
      await expect(thread.getByRole("searchbox")).toBeVisible();
      await page.keyboard.press("Escape");
      await expect(shortcut).toBeFocused();
    }
    const remote = board.locator(".fc-list section").filter({ hasText: chain });
    await remote.locator(".fc-list-agent").filter({ hasText: direction === "sent" ? "target-agent" : "source-agent" }).press("Enter");
    await expect(board.getByLabel("Exact message address")).toHaveValue(other + "@" + chain);
    await board.locator(".fc-contacts > summary").press("Enter");
    const local = board.locator(".fc-contacts li").filter({ hasText: agent });
    await local.getByRole("button", { name: "View conversation" }).press("Enter");
    const history = board.locator(".mx-evidence");
    await expect(history).toContainText("Network · " + chain);
    await expect(history.locator("summary")).toHaveCount(1);
    await history.locator("summary").press("Enter");
    await expect(history).toContainText("completed exactly once after restart");
    await expect(history).not.toContainText("local discussion");
    await page.keyboard.press("Escape");
    await expect(local.getByRole("button")).toBeFocused();
  } else {
    await expect(page.getByText("Your federation starts here")).toBeVisible();
    await expect(explore).toHaveCount(0);
  }
  await button("Return to map").click();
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
  const openNetwork = dialog.getByRole("button", { name: "View network conversation" });
  await openNetwork.press("Enter");
  const conversation = page.getByRole("dialog", { name: "Network conversation" });
  await expect(conversation).toContainText("Local agent · " + agent);
  await expect(conversation).toContainText("Remote agent · " + other);
  await expect(conversation).toContainText("Network · " + chain);
  await expect(conversation.locator("summary")).toHaveCount(1);
  await conversation.locator("summary").press("Enter");
  await expect(conversation).toContainText("completed exactly once after restart");
  await expect(conversation).not.toContainText("local discussion");
  await expect(conversation.getByText("View network conversation")).toHaveCount(0);
  await page.keyboard.press("Escape");
  await expect(openNetwork).toBeFocused();
  await expect(search).toHaveValue("completed exactly once after restart");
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
