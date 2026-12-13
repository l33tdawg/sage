import { expect } from "@playwright/test";
import { file, mcp, openMap } from "./explorer-live-flow.mjs";

export async function exerciseActivity(node, binary, restart) {
  await openMap(node);
  const { page, rpc } = node;
  const feed = page.locator(".mx-live-feed");
  const rows = feed.getByRole("list", { name: "Recent activity" });
  const state = feed.locator(".mx-live-state");
  const timeout = 20000;
  await expect(state).toHaveText("Live activity", { timeout });
  await feed.locator(".mx-live-toggle").press("Enter");

  async function commitAndCheck(phase) {
    const content = "Orchid transit timetable " + phase;
    const saved = await file(binary, node, content);
    await expect(rows).toContainText("Memory committed", { timeout });
    const source = rows.getByRole("button", { name: /View source trail/ });
    await source.press("Enter", { timeout });
    const trail = page.getByRole("dialog", { name: "Source trail" });
    await expect(trail).toContainText(content, { timeout });
    await trail.getByText("Record ID and content hash").click();
    await expect(trail.getByText(saved.record.id, { exact: true })).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(source).toBeFocused();
    const result = await mcp(binary, node, "sage_recall", {
      query: content,
      domain: node.domain,
    });
    expect(JSON.stringify(result.memories)).toContain(saved.record.id);
    await expect(rows).toContainText("Retrieval", { timeout });
    await expect(feed).not.toContainText("Orchid transit");
    const block = rows.locator("li").filter({
      hasText: /Block minted · #\d+ · [1-9]\d* transaction/,
    }).first();
    await expect(block).toBeVisible({ timeout });
    const [, height, count] = (await block.innerText()).match(/#(\d+) · (\d+)/);
    const response = await fetch(rpc + "/block?height=" + height, {
      signal: AbortSignal.timeout(3000),
    });
    const { result: { block: committed } } = await response.json();
    expect(committed.header.height).toBe(height);
    expect(committed.data.txs).toHaveLength(Number(count));
    console.log(phase, "verified block", height, "transactions", count);
    return BigInt(height);
  }

  const before = await commitAndCheck("before restart");
  await restart(node, async () => {
    await expect(state).toHaveText("Activity offline", { timeout });
    await expect(rows.locator("li")).toHaveCount(0);
  }, { keepPage: true });
  await expect(state).toHaveText("Live activity", { timeout });
  await expect(feed.locator(".mx-live-toggle")).toHaveAttribute("aria-expanded", "true");
  await expect(rows).not.toContainText("Memory committed");
  const after = await commitAndCheck("after restart");
  expect(after).toBeGreaterThan(before);
  console.log("PASS: live activity across a native daemon restart");
}
