import { expect } from "@playwright/test";
import { api, openMap } from "./explorer-live-flow.mjs";

const term = "meridian";
const size = 207;
const rows = Array.from({ length: size }, (_, i) => ({
  memory_id: "sample-" + i,
  domain_tag: "survey",
  memory_type: "fact",
  confidence_score: 0.92,
  content: `Station ${i} recorded ${i % 3 === 0 ? "meridian meridian" : "meridian weather"} samples`,
}));

export async function exerciseSearch(node, restart) {
  await openMap(node);
  // Small batches keep each request within the dashboard timeout. Each
  // record still goes through the operator import and the local voter.
  for (let i = 0; i < size; i += 10) {
    const batch = rows.slice(i, i + 10);
    const preview = await node.page.evaluate(async (batch) => {
      const { importPreview } = await import("/ui/js/api.js");
      const text = batch.map((row) => JSON.stringify(row)).join("\n");
      return importPreview(new File([text], "survey.jsonl"));
    }, batch);
    expect(preview.total, preview.error).toBe(batch.length);
    const receipt = await api(node, "importConfirm", preview.import_id);
    expect(receipt.imported, JSON.stringify(receipt.errors)).toBe(batch.length);
    console.log("Submitted", i + batch.length);
  }
  // A vote between pages invalidates the previous snapshot. Only retry
  // while waiting for the initial import to settle, never during inspection.
  await expect
    .poll(
      async () => {
        try {
          return (await inventory(node)).length;
        } catch (err) {
          if (
            err.message.includes("invalid or stale memory-search continuation")
          )
            return 0;
          throw err;
        }
      },
      { timeout: 90000 },
    )
    .toBe(size);
  const before = await inspect(node);
  await restart(node);
  expect(await inspect(node)).toEqual(before);
  console.log("PASS: ranked search before and after restart");
}

async function inventory(node) {
  const found = [];
  const seen = new Set();
  let cursor;
  do {
    const result = await api(node, "fetchMemories", {
      q: term,
      status: "committed",
      limit: 200,
      cursor,
    });
    found.push(...(result.memories ?? []));
    cursor = result.next_cursor;
    if (seen.has(cursor)) throw Error("Repeated page");
    seen.add(cursor);
    if (found.length > size) throw Error("Unexpected extra results");
  } while (cursor);
  return found;
}

async function inspect(node) {
  const records = await inventory(node);
  expect(records.map((r) => r.content).sort()).toEqual(
    rows.map((r) => r.content).sort(),
  );
  const expected = [...records].sort(
    (a, b) =>
      Number(b.content.includes("meridian meridian")) -
        Number(a.content.includes("meridian meridian")) ||
      (a.memory_id < b.memory_id ? -1 : a.memory_id > b.memory_id ? 1 : 0),
  );
  expect(records.map((r) => r.memory_id)).toEqual(
    expected.map((r) => r.memory_id),
  );
  await openMap(node);
  const page = node.page;
  await page.getByRole("searchbox").fill(term);
  await page.getByRole("button", { name: "Search library" }).click();
  const cards = page.locator(".memory-card-content");
  const more = page.getByRole("button", { name: "Load more matches" });
  for (const count of [100, 200, size]) {
    await expect(cards).toHaveCount(count, { timeout: 15000 });
    if (count > 100)
      await expect(
        page.locator(".library-inspect").nth(count === 200 ? 100 : 200),
      ).toBeFocused();
    expect(await cards.allTextContents()).toEqual(
      records.slice(0, count).map((r) => r.content),
    );
    if (count < size) await more.press("Enter");
  }
  await expect(more).toHaveCount(0);
  console.log("Verified ranked pages", records.length);
  return records.map((r) => r.memory_id);
}
