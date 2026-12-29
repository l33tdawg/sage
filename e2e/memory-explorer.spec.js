import { test, expect } from "@playwright/test";
import { readFileSync } from "node:fs";
import path from "node:path";

import { fixture, graph, denseScene } from "../web/testdata/explorer-scene.mjs";
const AXE_PATH =
  process.env.SAGE_AXE_PATH || path.resolve("node_modules/axe-core/axe.min.js");

async function openTimeline(root) {
  const details = root.locator(".mx-time-disclosure");
  if ((await details.count()) > 0 && (await details.getAttribute("open")) === null) {
    await details.locator(".mx-time-summary").click();
  }
}

async function open(page, snapshot = graph, { missingSurface = false } = {}) {
  page.setDefaultTimeout(8000);
  let denied = false;
  await page.route("**/*", (route) => {
    const { pathname, search } = new URL(route.request().url());
    if (missingSurface && pathname === "/ui/assets/brain.obj")
      return route.abort();
    if (pathname === "/")
      return route.fulfill({ contentType: "text/html", body: fixture });
    if (
      pathname === "/v1/dashboard/memory/graph" &&
      search === "?limit=250&status=committed"
    )
      return denied
        ? route.fulfill({ status: 403 })
        : route.fulfill({ json: snapshot });
    if (
      !/^\/ui\/(js\/(vendor\/)?[\w.-]+\.js|css\/[\w.-]+\.css|assets\/brain\.obj)$/.test(
        pathname,
      )
    )
      return route.abort();
    return route.fulfill({ path: "web/static/" + pathname.slice(4) });
  });
  await page.goto("http://explorer.test/");
  await expect(page.getByRole("status")).toContainText("Partial results");
  if (missingSurface)
    await expect(page.getByText(/Brain unavailable/)).toBeVisible();
  else await page.waitForFunction(() => window.framesDrawn > 0);
  return () => {
    denied = true;
  };
}
test("only visible recorded links survive search, playback and refresh", async ({
  page,
}) => {
  const deny = await open(page);
  const details = page.locator("aside"),
    list = page.locator(".mx-list");
  await expect(details.locator("blockquote")).toHaveText(
    "Decision <em>approved</em>",
  );
  await expect(details.locator(".mx-item")).toHaveCount(1);
  await page.getByText("Follow thread").click();
  await expect(list.locator("button.mx-item")).toHaveCount(3);
  await expect(list).not.toContainText("Unrelated");
  await expect(details.locator("blockquote")).toHaveText(
    "Decision <em>approved</em>",
  );
  await openTimeline(page);
  await page.getByRole("slider").fill("0");
  await expect(details.locator("blockquote")).toHaveText("First observation");
  await expect(details.locator(".mx-item")).toHaveCount(0);
  await page.getByText("Latest", { exact: true }).click();
  await details.getByText(/Parent record/).click();
  await expect(details).toContainText("Supported by");
  await expect(details).toContainText("Child record");
  await page.getByRole("searchbox").fill("Atlas");
  await expect(details.locator(".mx-item")).toHaveCount(0);
  await page.getByText("Clear filters").click();
  await page.getByRole("slider").fill("0");
  await expect(list.locator("button.mx-item")).toHaveCount(1);
  await page.getByRole("button", { name: "Play", exact: true }).click();
  await expect(list.locator("button.mx-item")).toHaveCount(4, {
    timeout: 6500,
  });
  deny();
  await page.getByText("Refresh").click();
  await expect(page.getByRole("alert")).toBeVisible();
  await expect(page.locator("canvas,aside,.mx-list")).toHaveCount(0);
});

test("malformed search metadata clears stale results and allows retry on older records", async ({ page }) => {
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  await open(page);
  let metadata;
  await page.route("**/memory/graph?**", route => route.fulfill({
    json: { ...graph, nodes: [{ ...graph.nodes[3], ...metadata }] },
  }));
  for (const invalid of [{ tags: {} }, { tags: "review" }, { memory_type: 4 }]) {
    metadata = invalid;
    await page.getByText("Refresh", { exact: true }).click();
    await expect(page.getByRole("alert")).toContainText("Couldn’t load memories");
    await expect(page.locator("aside,.mx-list")).toHaveCount(0);
    metadata = { tags: null, memory_type: null };
    await page.getByText("Try again", { exact: true }).click();
    await page.getByLabel("Search loaded memories").fill("Decision");
    await expect(page.locator("aside blockquote")).toContainText("approved");
  }
  expect(errors).toEqual([]);
});

test("a slow graph retry stays focused and repeated Enter does not restart it", async ({ page }) => {
  const deny = await open(page);
  deny();
  const refresh = page.getByRole("button", { name: "Refresh", exact: true });
  await refresh.press("Enter");
  const retry = page.getByRole("button", { name: "Try again", exact: true });
  await expect(retry).toBeVisible();
  const pending = Promise.withResolvers();
  let requests = 0;
  await page.route("**/memory/graph?**", (route) => {
    if (++requests === 1) pending.resolve(route);
    else return route.abort();
  });
  await retry.press("Enter");
  const request = await pending.promise;
  await expect(retry).toBeFocused();
  await expect(retry).toBeDisabled();
  await expect(page.getByRole("status")).toContainText("Loading committed memories");
  await page.keyboard.press("Enter");
  await page.keyboard.press("Space");
  await request.fulfill({ json: graph });
  await expect(refresh).toBeFocused();
  expect(requests).toBe(1);
});

test("keyboard camera settles, reduced motion responds without inertia, and tour fits mobile", async ({
  page,
}) => {
  await open(page);
  const canvas = page.locator("canvas");
  const count = () => page.evaluate(() => window.framesDrawn);
  await canvas.press("ArrowRight");
  await page.waitForFunction(() => window.framesDrawn > 3);
  await page.waitForTimeout(1400);
  const idle = await count();
  await page.waitForTimeout(150);
  expect(await count()).toBe(idle);

  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.waitForTimeout(150);
  const baseline = await count();
  await canvas.press("ArrowLeft");
  await page.waitForFunction((n) => window.framesDrawn > n, baseline);
  await page.waitForTimeout(200);
  expect(await count()).toBe(baseline + 1);
  await page.setViewportSize({ width: 350, height: 730 });
  expect(
    await page
      .locator(".memory-explorer")
      .evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBeTruthy();
  await page.getByRole("button", { name: "Quick tour" }).click();
  await page.getByText("Next", { exact: true }).click();
  await expect(page.getByRole("dialog")).toContainText("Follow the evidence");
  await page.keyboard.press("Escape");
  await page.getByText("Connect agent", { exact: true }).first().click();
  await page.waitForFunction(() => window.setupRequested);
});

test("increased contrast raises dashboard and Explorer token separation in both themes", async ({
  page,
}) => {
  await page.emulateMedia({ contrast: "more", reducedMotion: "reduce" });
  await open(page);
  await page.evaluate(() =>
    document.documentElement.removeAttribute("data-theme"),
  );
  const tokens = () =>
    page.evaluate(() => {
      const root = getComputedStyle(document.documentElement);
      const body = getComputedStyle(document.body);
      return {
        background: body.backgroundColor,
        color: body.color,
        border: root.getPropertyValue("--border").trim(),
        primary: root.getPropertyValue("--primary").trim(),
        accent: root.getPropertyValue("--accent").trim(),
      };
    });
  await expect.poll(tokens).toEqual({
    background: "rgb(0, 0, 0)",
    color: "rgb(255, 255, 255)",
    border: "#94a3b8",
    primary: "#67e8f9",
    accent: "#6ee7b7",
  });
  await page.evaluate(() =>
    document.documentElement.setAttribute("data-theme", "light"),
  );
  await expect.poll(tokens).toEqual({
    background: "rgb(255, 255, 255)",
    color: "rgb(0, 0, 0)",
    border: "#475569",
    primary: "#004c66",
    accent: "#065f46",
  });
  expect(
    await page
      .locator(".memory-explorer")
      .evaluate((element) => element.scrollWidth <= element.clientWidth + 1),
  ).toBe(true);
});

const taskId = "a27fda6a-b651-4d68-9f0a-c989179aa41d";
const pipeId = "pipe-2168de01-c597-402b-8fec-b40f56f22d99";
const evidenceGraph = {
  ...graph,
  nodes: graph.nodes.map((n, i) =>
    i === 3
      ? { ...n, id: taskId, memory_type: "task" }
      : i === 0
        ? { ...n, tags: [pipeId] }
        : n,
  ),
};
async function mapFiling(page, record = evidenceGraph.nodes[3]) {
  const filing = {
    id: record.id,
    author: record.agent,
    domain: record.domain,
    status: "committed",
    content: record.content,
    content_hash: "a".repeat(64),
  };
  await page.route(`**/dashboard/memory/${record.id}/lineage*`, (r) =>
    r.fulfill({
      json: {
        record: filing,
        chain_id: "local",
        sources: [],
        derivatives: [],
        signers: [],
      },
    }),
  );
  return filing;
}
test("task authorship, pickup and last assignment remain distinct; revoked board removes details", async ({
  page,
}) => {
  await open(page, evidenceGraph);
  let denied = false;
  await page.route(`**/dashboard/tasks/${taskId}/ownership`, (route) =>
    denied
      ? route.fulfill({ status: 403 })
      : route.fulfill({
          json: {
            memory_id: taskId,
            domain_tag: "Design",
            submitting_agent: "Lin",
            task_status: "done",
            assignee: "Mira",
            task_picked_up_by: "Iris",
            task_picked_up_at: "2026-01-04T02:00:00Z",
            task_status_updated_at: "2026-01-05T01:00:00Z",
            notices: [
              { version: 3, agent: "Mira", created_at: "2026-01-04T00:00:00Z" },
              {
                version: 1,
                agent: "Rivet",
                created_at: "2026-01-03T01:00:00Z",
                acknowledged_at: "2026-01-03T03:00:00Z",
              },
            ],
            truncated: false,
          },
        }),
  );
  await page.getByText("Task ownership", { exact: true }).click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toContainText("Filed by Lin");
  await expect(dialog.locator("dd")).toHaveText([
    "Done",
    "Mira",
    /^Iris/,
    /2026/,
  ]);
  await expect(dialog.locator("li strong")).toHaveText(["Mira", "Rivet"]);
  await expect(dialog.locator("li").last()).toContainText("Acknowledged");
  await expect(dialog).toContainText("Gap in the retained notices");
  await expect(dialog).not.toContainText("Completed by");
  denied = true;
  await dialog.getByText("Refresh records").click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText("Iris");
  await expect(dialog).not.toContainText("Rivet");
  await page.keyboard.press("Escape");
  await openTimeline(page);
  await page.getByRole("slider").fill("0");
  await expect(page.getByText("Search messages")).toBeDisabled();
  await expect(page.getByText("Find message references")).toHaveCount(0);
});

test("live audit trail joins verified lineage, local task history and message checks under one cutoff", async ({
  page,
}) => {
  await open(page, evidenceGraph);
  const selected = evidenceGraph.nodes[3];
  let lineageAllowed = true;
  let taskAllowed = true;
  let includeSource = true;
  const filing = {
    id: taskId,
    author: "Lin",
    domain: "Design",
    status: "committed",
    content: selected.content,
    content_hash: "a".repeat(64),
    created_at: "2026-01-04T00:00:00Z",
  };
  const source = {
    id: "1",
    author: "Mira",
    domain: "Design",
    status: "committed",
    content: "Seed observation",
    content_hash: "b".repeat(64),
    created_at: "2026-01-02T01:00:00Z",
  };
  await page.route(`**/dashboard/memory/${taskId}/lineage*`, route => {
    const reveal = new URL(route.request().url()).searchParams.get("message") === "1";
    return lineageAllowed
      ? route.fulfill({
          json: {
            chain_id: "local",
            local_task: true,
            record: filing,
            sources: includeSource ? [source] : [],
            derivatives: [],
            signers: ["signer-a"],
            child_window: 32,
            message_citation: {
              part: "request",
              from: "Atlas",
              to: "Mira",
              message_id: pipeId,
              sent_at: "2026-01-02T12:00:00Z",
              ...(reveal ? { text: "Please review " + taskId } : {}),
            },
          },
        })
      : route.fulfill({ status: 403 });
  });
  await page.route(`**/dashboard/tasks/${taskId}/ownership*`, route =>
    taskAllowed
      ? route.fulfill({
          json: {
            memory_id: taskId,
            domain_tag: "Design",
            submitting_agent: "Lin",
            agent_is_root: false,
            content: selected.content,
            task_status: "done",
            assignee: "Mira",
            task_picked_up_by: "Mira",
            participant_names: {
              Lin: "Lin Tao",
              Mira: "Mira Chen",
              Iris: "Iris",
            },
            changes: [
              {
                sequence: "4",
                recorded_at: "2026-01-05T01:00:00Z",
                operation: "agent_status",
                version: 3,
                actor: "Mira",
                prior_status: "in_progress",
                next_status: "done",
                prior_assignee: "Mira",
                next_assignee: "Mira",
                prior_pickup: "Mira",
                next_pickup: "Mira",
              },
              {
                sequence: "3",
                recorded_at: "2026-01-04T12:00:00Z",
                operation: "assignment",
                version: 2,
                prior_status: "planned",
                next_status: "planned",
                prior_assignee: "Lin",
                next_assignee: "Mira",
                prior_pickup: "",
                next_pickup: "",
              },
              {
                sequence: "2",
                recorded_at: "2026-01-04T06:00:00Z",
                operation: "pickup",
                version: 1,
                actor: "Mira",
                prior_status: "planned",
                next_status: "in_progress",
                prior_assignee: "Mira",
                next_assignee: "Mira",
                prior_pickup: "",
                next_pickup: "Mira",
              },
              {
                sequence: "1",
                recorded_at: "2026-01-03T00:00:00Z",
                operation: "board_status",
                version: 1,
                prior_status: "planned",
                next_status: "planned",
                prior_assignee: "Lin",
                next_assignee: "Lin",
                prior_pickup: "",
                next_pickup: "",
              },
            ],
            notices: [
              { version: 2, agent: "Mira", created_at: "2026-01-04T12:00:00Z" },
              {
                version: 1,
                agent: "Lin",
                created_at: "2026-01-03T00:00:00Z",
                acknowledged_at: "2026-01-03T02:00:00Z",
              },
            ],
            replacements: [],
            changes_truncated: false,
            truncated: false,
          },
        })
      : route.fulfill({ status: 403 }),
  );
  await page.route("**/dashboard/pipeline?**", route =>
    route.fulfill({
      json: {
        items: [
          {
            pipe_id: pipeId,
            from_agent: "Atlas",
            to_agent: "Mira",
            created_at: "2026-01-02T12:00:00Z",
            payload: "Please review " + taskId,
            status: "pending",
          },
        ],
      },
    }),
  );

  await page.getByRole("button", { name: "Trace audit trail" }).click();
  const dialog = page.getByRole("dialog", { name: "Audit trail" });
  await expect(dialog.getByText("Read-only audit trail")).toBeVisible();
  const recordEvent = dialog.locator('.mx-audit-event[data-kind="record"]');
  await expect(recordEvent).toContainText("Consensus record");
  await expect(recordEvent).toContainText(selected.content);
  await expect(recordEvent).toContainText("Filed by Lin");
  await expect(dialog.locator('.mx-audit-event[data-kind="source"]')).toContainText(
    "Seed observation",
  );
  const citation = dialog.locator('.mx-audit-event[data-kind="citation"]');
  await expect(citation).toContainText("Filing citation");
  await expect(citation).toContainText(pipeId);
  await expect(citation).toContainText("Atlas");
  await expect(citation).toContainText("Mira");
  await expect(dialog.locator('.mx-audit-event[data-kind="task-change"]')).toHaveCount(4);
  await expect(dialog.locator('.mx-audit-event[data-kind="notice"]')).toHaveCount(2);
  await expect(dialog).toContainText("Completed by Mira Chen · Mira");
  await expect(dialog).toContainText("Reassigned on the board");
  await expect(dialog).toContainText("Lin Tao · Lin → Mira Chen · Mira");
  await expect(dialog).toContainText("Local task change");
  await expect(dialog).toContainText("outside consensus");
  await page.addScriptTag({ content: readFileSync(AXE_PATH, "utf8") });
  for (const theme of ["dark", "light"]) {
    await page.evaluate((nextTheme) => {
      if (nextTheme === "light")
        document.documentElement.setAttribute("data-theme", "light");
      else document.documentElement.removeAttribute("data-theme");
    }, theme);
    const violations = await page.evaluate(async () => {
      const result = await window.axe.run(document.querySelector("dialog.mx-audit"), {
        runOnly: {
          type: "tag",
          values: ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa"],
        },
      });
      return result.violations
        .filter((item) => item.impact === "critical" || item.impact === "serious")
        .map((item) => ({
          id: item.id,
          impact: item.impact,
          help: item.help,
          nodes: item.nodes.slice(0, 4).map((node) => ({
            target: node.target,
            html: node.html,
            summary: node.failureSummary,
          })),
        }));
    });
    expect(violations, `audit trail axe ${theme} violations`).toEqual([]);
  }
  await page.setViewportSize({ width: 350, height: 800 });
  expect(
    await dialog.evaluate((element) => element.scrollWidth <= element.clientWidth + 1),
  ).toBe(true);
  await page.setViewportSize({ width: 1280, height: 720 });
  const cutoff = dialog.getByLabel("Audit trail cutoff");
  await cutoff.fill("1");
  await expect(dialog.locator(".mx-audit-time b")).toContainText("Through");
  await expect(dialog.locator(".mx-audit-time b")).not.toContainText("Time not recorded");
  await expect(dialog.locator('.mx-audit-event[data-kind="source"]')).toBeVisible();
  await expect(dialog.locator('.mx-audit-event[data-kind="citation"]')).toBeVisible();
  await expect(dialog.locator('.mx-audit-event[data-kind="task-change"]')).toHaveCount(0);
  await expect(dialog.getByLabel("Filter audit trail by contributor").locator('option[value="Lin"]')).toHaveCount(0);
  await dialog.getByRole("button", { name: "Next audit time" }).click();
  await expect(dialog).toContainText("Assignment notice · version 1");
  await expect(dialog).not.toContainText("Acknowledged");
  const byActor = dialog.getByLabel("Filter audit trail by contributor");
  await byActor.selectOption("Lin");
  await dialog.getByRole("button", { name: "Previous audit time" }).click();
  await expect(byActor.locator('option[value="Lin"]')).toHaveCount(0);
  await expect(dialog).toContainText("No authorized events match");
  await dialog.getByRole("button", { name: "Next audit time" }).click();
  await expect(byActor).toHaveValue("Lin");
  await byActor.selectOption("");
  // Dropping an earlier source must not advance the selected time on refresh.
  includeSource = false;
  await dialog.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(dialog).toContainText("Assignment notice · version 1");
  await expect(dialog).not.toContainText("Seed observation");
  await expect(dialog).not.toContainText("Acknowledged");
  await dialog.getByRole("button", { name: "Next audit time" }).click();
  await expect(dialog.locator('.mx-audit-event[data-kind="acknowledgment"]')).toContainText(
    "Acknowledged assignment notice · version 1",
  );
  await expect(dialog).not.toContainText("Filed by Lin");
  includeSource = true;
  await dialog.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(dialog).toContainText("Seed observation");
  await dialog.getByRole("button", { name: "Latest" }).click();
  await expect(dialog).toContainText("Completed by Mira Chen · Mira");

  const contributor = dialog.getByLabel("Filter audit trail by contributor");
  await contributor.selectOption("Mira");
  await expect(dialog.locator('.mx-audit-event[data-kind="notice"]')).toHaveCount(1);
  await expect(dialog.locator('.mx-audit-event[data-kind="notice"]')).toContainText(
    "Mira Chen · Mira",
  );
  await expect(dialog).not.toContainText("Assignment notice · version 1");
  await expect(dialog).not.toContainText("Filed by Lin");
  await contributor.selectOption("");
  const search = dialog.getByLabel("Search this audit trail");
  await search.fill(pipeId);
  await expect(dialog.locator('.mx-audit-event')).toHaveCount(1);
  await expect(dialog).toContainText("Cited request");
  await search.fill("");

  await dialog.getByRole("button", { name: "Search messages for this record" }).click();
  await expect(dialog.getByRole("heading", { name: "Messages tied to this record" })).toBeVisible();
  await expect(dialog.locator("summary")).toHaveCount(1);
  await dialog.locator("summary").click();
  await expect(dialog).toContainText("Please review " + taskId);
  await expect(dialog).toContainText("Filer cited this request");
  await dialog.getByRole("button", { name: "Back to audit trail" }).click();
  await expect(dialog.getByText("Read-only audit trail")).toBeVisible();

  lineageAllowed = false;
  await dialog.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(dialog.getByRole("alert")).toContainText("Evidence is hidden");
  await expect(dialog).not.toContainText("Seed observation");
  await expect(dialog).not.toContainText("Completed by Mira Chen · Mira");

  lineageAllowed = true;
  taskAllowed = false;
  await dialog.getByRole("button", { name: "Try again" }).click();
  await expect(dialog.getByRole("alert")).toContainText("Evidence is hidden");
  await expect(dialog).not.toContainText("Seed observation");
  await expect(dialog).not.toContainText("Completed by Mira Chen · Mira");
});

test("message lookup uses whole IDs, supports reply search and reverse navigation, and clears denied content", async ({
  page,
}) => {
  await open(page, evidenceGraph);
  await mapFiling(page);
  let denied = false;
  await page.route("**/dashboard/pipeline?**", (route) =>
    denied
      ? route.fulfill({ status: 403 })
      : route.fulfill({
          json: {
            items: [
              {
                pipe_id: pipeId,
                from_name: "Rivet",
                to_name: "Mira",
                payload: "Please review " + taskId,
                result: "Both trials passed",
                status: "completed",
              },
              {
                pipe_id: pipeId + "2",
                from_name: "Other",
                payload: "Similar " + taskId + "4",
                status: "pending",
              },
            ],
          },
        }),
  );
  await page.getByText("Find message references").click();
  const dialog = page.getByRole("dialog");
  await expect(dialog.locator("summary")).toHaveCount(1);
  await dialog.getByRole("checkbox").uncheck();
  await expect(dialog.locator("summary")).toHaveCount(2);
  await dialog.getByRole("searchbox").fill("Mira trials");
  await dialog.locator("summary").click();
  await expect(dialog).toContainText("Both trials passed");
  await expect(dialog).toContainText("Message or reply mentions memory ID");
  await dialog.getByText("First observation").click();
  await expect(page.locator("aside blockquote")).toHaveText(
    "First observation",
  );
  await page.getByText("Search messages").click();
  await dialog.locator("summary").first().click();
  denied = true;
  await dialog.getByText("Refresh records").click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText("Both trials passed");
});

test("map message references check beyond the excerpt, preserve tags and reject a replaced filing", async ({
  page,
}) => {
  const tag = "tag-message-0000001";
  const prefix = "Project review. ".repeat(15);
  const selected = {
    ...evidenceGraph.nodes[3],
    content: prefix.slice(0, 200) + "...",
    tags: [tag],
  };
  await open(page, {
    ...evidenceGraph,
    nodes: [...evidenceGraph.nodes.slice(0, 3), selected],
  });
  const source = await mapFiling(page, selected);
  source.content = prefix + "Full text only " + pipeId;
  let pages = 0;
  await page.route("**/dashboard/pipeline?**", (r) => {
    pages++;
    return r.fulfill({
      json: {
        items: [
          { pipe_id: pipeId, payload: "Beyond preview" },
          { pipe_id: tag, payload: "Tagged request" },
        ],
        next_cursor: "older",
        has_more: true,
      },
    });
  });
  await page.getByText("Find message references").click();
  const d = page.getByRole("dialog");
  await expect(d.locator("summary")).toHaveCount(2);
  await expect(d).toContainText("Record mentions message ID");
  await expect(d).toContainText("Tag mentions message ID");
  await expect(d).not.toContainText("Full text only");
  source.content_hash = "b".repeat(64);
  await d.getByText("Search older messages", { exact: true }).click();
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Beyond preview");
  expect(pages).toBe(1);
});

test("map message lookup only uses visible text on explicit pre-activation, never after a verified page", async ({
  page,
}) => {
  await open(page, evidenceGraph);
  let mode = "unavailable",
    reads = 0;
  await page.route(`**/dashboard/memory/${taskId}/lineage*`, (r) =>
    mode === "active"
      ? r.fulfill({
          json: {
            chain_id: "local",
            sources: [],
            derivatives: [],
            signers: [],
            record: {
              id: taskId,
              author: "Lin",
              domain: "Design",
              content: evidenceGraph.nodes[3].content,
              content_hash: "a".repeat(64),
              status: "committed",
            },
          },
        })
      : r.fulfill({
          status: 503,
          headers: mode === "inactive" ? { "Sage-Lineage": "inactive" } : {},
        }),
  );
  await page.route("**/dashboard/pipeline?**", (r) => {
    reads++;
    return r.fulfill({
      json: { items: [{ pipe_id: pipeId, payload: "Review " + taskId }] },
    });
  });
  await page.getByText("Find message references").click();
  const d = page.getByRole("dialog");
  await expect(d.getByRole("alert")).toBeVisible();
  expect(reads).toBe(0);
  mode = "inactive";
  await d.getByRole("button", { name: "Try again" }).click();
  await expect(d).toContainText("Source trails aren’t active here");
  await expect(d.locator("summary")).toHaveCount(1);
  mode = "active";
  await d.getByText("Refresh records").click();
  await expect(d).toContainText("The selected memory is checked");
  mode = "inactive";
  await d.getByText("Refresh records").click();
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d.locator("summary")).toHaveCount(0);
  expect(reads).toBe(2);
});

test("completion journals resolve only to visible system observations", async ({
  page,
}) => {
  const journal = {
    ...graph.nodes[0],
    id: taskId,
    agent: "sage-system",
    domain: "agent-pipeline",
    memory_type: "observation",
    content: "Completion journal",
  };
  await open(page, { ...graph, nodes: [journal, ...graph.nodes] });
  await mapFiling(page, journal);
  await page.route("**/dashboard/pipeline?**", (route) =>
    route.fulfill({
      json: {
        items: [
          {
            pipe_id: pipeId,
            from_name: "Rivet",
            status: "completed",
            journal_id: taskId,
          },
          {
            pipe_id: pipeId + "2",
            from_name: "Mira",
            status: "completed",
            journal_id: "hidden-id",
          },
          {
            pipe_id: pipeId + "3",
            from_name: "Iris",
            status: "completed",
            journal_id: "3",
          },
        ],
      },
    }),
  );
  await page.getByText("Search messages").click();
  const dialog = page.getByRole("dialog");
  await expect(dialog.locator("summary")).toHaveCount(3);
  for (const row of await dialog.locator("summary").all()) await row.click();
  await expect(dialog.locator(".mx-item")).toHaveCount(1);
  await expect(dialog).not.toContainText("hidden-id");
  await dialog
    .getByText("Recorded completion journal", { exact: false })
    .click();
  await expect(page.locator("aside blockquote")).toHaveText(
    "Completion journal",
  );
  await page.getByText("Find message references").click();
  await expect(dialog.locator("summary")).toHaveCount(1);
  await expect(dialog.locator("summary")).toContainText("Rivet");
});

test("the task board uses the same evidence and never treats attribution as proof of completion", async ({
  page,
}) => {
  const task = {
    memory_id: taskId,
    submitting_agent: "Lin",
    domain_tag: "Design",
    content: "[TASK] Check the handoff",
    assignee: "Mira",
    task_status: "done",
    created_at: new Date().toISOString(),
    notices: [],
  };
  await page.addInitScript(() =>
    localStorage.setItem("sage-help-dismissed", "1"),
  );
  await page.route("**/*", (route) => {
    const { pathname } = new URL(route.request().url());
    if (pathname.startsWith("/ui/") && !pathname.includes(".."))
      return route.fulfill({
        path: "web/static/" + (pathname.slice(4) || "index.html"),
      });
    if (pathname.endsWith("/auth/check"))
      return route.fulfill({
        json: { auth_required: true, authenticated: true },
      });
    if (pathname === "/v1/dashboard/tasks")
      return route.fulfill({ json: { tasks: [task], total: 1 } });
    if (pathname === `/v1/dashboard/tasks/${taskId}/ownership`)
      return route.fulfill({ json: task });
    return route.fulfill({ json: { completed: true, done: true } });
  });
  await page.goto("http://explorer.test/ui/#/tasks");
  await expect(page.locator(".kanban-card-attribution")).toContainText(
    "Attributed to Mira",
  );
  const button = page.getByRole("button", { name: /Inspect ownership/ });
  await button.click();
  const dialog = page.getByRole("dialog", { name: "Task ownership" });
  await expect(dialog).toContainText("No assignment notices retained");
  await expect(dialog).toContainText("doesn’t identify who closed");
  await page.keyboard.press("Escape");
  await expect(button).toBeFocused();
});

for (const cited of [false, true]) {
  test(`source trail retires withdrawn neighbors and pins retries (citation: ${cited})`, async ({ page }) => {
    await page.clock.install();
    await open(page);
    const record = {
      id: "3", domain: "Design", author: "Lin", status: "committed",
      content: "Full retained decision", content_hash: "a".repeat(64),
    };
    const neighbor = {
      ...record, id: "earlier", author: "Previous reviewer",
      content: "Restricted notes", content_hash: "b".repeat(64),
    };
    const trail = {
      chain_id: "local", record, sources: [neighbor], derivatives: [],
      signers: ["Review group"],
      ...(cited && { message_citation: {
        message_id: "private-receipt", part: "request", from: "Mira",
        to: "Lin", sent_at: "2026-11-01T12:00:00Z",
      } }),
    };
    const requests = [];
    await page.route("**/dashboard/memory/3/lineage*", (r) => {
      requests.push(new URL(r.request().url()).search);
      return r.fulfill({ json: trail });
    });
    await page.getByText("View source trail").click();
    const d = page.getByRole("dialog", { name: "Source trail" });
    const refresh = d.getByRole("button", { name: "Refresh", exact: true });
    await expect(d).toContainText("Restricted notes");
    trail.sources = [];
    await page.clock.fastForward(15500);
    await expect(d.getByRole("alert")).toBeVisible();
    await expect(d.getByRole("heading")).toBeFocused();
    await expect(d).not.toContainText(/Restricted notes|Full retained decision|Review group|private-receipt/);
    trail.chain_id = "different";
    await refresh.press("Enter");
    await expect.poll(() => requests.length).toBe(3);
    await expect(d.getByRole("alert")).toBeVisible();
    await expect(d).not.toContainText("Full retained decision");
    trail.chain_id = "local";
    await refresh.press("Enter");
    await expect(d).toContainText("Full retained decision");
    await expect(d).not.toContainText("Restricted notes");
    expect(requests).toEqual(["", "", "", ""]);
  });
}

test("source trail ignores a late first read after disconnect", async ({ page }) => {
  await liveShell(page, (r) => r.fulfill({ json: evidenceGraph }));
  let late;
  await page.route("**/dashboard/memory/*/lineage", (r) => {
    if (!late) { late = r; return; }
    return r.fulfill({ status: 403 });
  });
  await page.getByText("View source trail").click();
  const d = page.locator(".mx-trail");
  await expect.poll(() => !!late).toBe(true);
  await page.evaluate(() => window.feed.onerror());
  await expect(d.getByRole("alert")).toBeVisible();
  await late.fulfill({ json: {
    chain_id: "local", sources: [], derivatives: [], signers: [],
    record: { id: taskId, domain: "Design", author: "Lin", status: "committed",
      content: "Outdated details", content_hash: "a".repeat(64) },
  } });
  await d.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Outdated details");
});

test("source trail follows exact declared records beyond the map and rechecks access on Back", async ({
  page,
}) => {
  await open(page);
  const focus = {
    id: "3",
    domain: "Design",
    author: "Lin",
    status: "committed",
    content: "Keep agent messages alongside their tasks.",
    content_hash: "a".repeat(64),
    created_at: "2026-01-04T00:00:00Z",
  };
  const source = {
    ...focus,
    id: "outside",
    author: "Mira",
    status: "challenged",
    content_hash: "b".repeat(64),
    content: "Two reviewers missed replies in their inbox.",
  };
  const trail = {
    record: focus,
    chain_id: "local",
    child_window: 32,
    sources: [source],
    derivatives: [],
    signers: ["Lin", "Rivet"],
  };
  let revoked = false,
    changed = false;
  await page.route("**/dashboard/memory/*/lineage", (route) => {
    if (route.request().url().endsWith("/3/lineage"))
      return revoked
        ? route.fulfill({ status: 404 })
        : route.fulfill({ json: trail });
    return route.fulfill({
      json: {
        ...trail,
        record: changed
          ? {
              ...source,
              content_hash: "c".repeat(64),
              content: "Changed record",
            }
          : source,
        sources: [],
        derivatives: [focus],
        signers: [],
      },
    });
  });
  const entry = page.getByRole("button", { name: "View source trail" });
  await entry.click();
  const d = page.getByRole("dialog", { name: "Source trail" });
  await expect(d.locator("li")).toHaveText(["Lin", "Rivet"]);
  await d.locator("summary").click();
  await expect(d.locator("code")).toHaveText(focus.content_hash);
  await d.getByText(source.content).click();
  await expect(d).toContainText("This record is disputed");
  await expect(d).toContainText("No creation-time signer");
  await expect(
    d.getByRole("button", { name: /Keep agent messages/ }),
  ).toBeVisible();
  await page.setViewportSize({ width: 375, height: 760 });
  expect(
    await d.evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBeTruthy();
  revoked = true;
  await d.getByRole("button", { name: "Back" }).click();
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText(focus.content);
  await expect(d).not.toContainText(source.content);
  revoked = false;
  await d.getByRole("button", { name: "Refresh" }).click();
  changed = true;
  await d.getByText(source.content).click();
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Changed record");
  await page.keyboard.press("Escape");
  await expect(entry).toBeFocused();
});

test("keyboard and mouse navigate only the visible verified neighborhood and restore the filtered explorer", async ({
  page,
}) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await open(page);
  const r = (id, status = "committed") => ({
    id,
    status,
    author: "Atlas",
    domain: "Design",
    content: "Evidence " + id,
    content_hash: "a".repeat(64),
    created_at: "2026-01-04T00:00:00Z",
  });
  const focus = r("3"),
    sources = Array.from({ length: 5 }, (_, i) =>
      r("src" + i, i === 4 ? "challenged" : "committed"),
    ),
    derivative = r("later");
  const data = {
    chain_id: "local",
    child_window: 32,
    signers: [],
    record: focus,
    sources,
    derivatives: [derivative],
  };
  await page.route("**/dashboard/memory/*/lineage", (route) => {
    const id = new URL(route.request().url()).pathname.split("/").at(-2);
    if (id === "3") return route.fulfill({ json: data });
    if (id === "later")
      return route.fulfill({
        json: {
          ...data,
          record: derivative,
          sources: [focus],
          derivatives: [],
        },
      });
    if (id === "src4")
      return route.fulfill({
        json: {
          ...data,
          record: sources[4],
          sources: [],
          derivatives: [focus],
        },
      });
    return route.fulfill({ status: 404 });
  });
  const query = page.getByRole("searchbox");
  await query.fill("Lin");
  const entry = page.getByRole("button", { name: "View source trail" });
  await entry.click();
  const d = page.getByRole("dialog", { name: "Source trail" });
  const pin = (label) => d.locator(".mx-pin").filter({ hasText: label });
  await expect(d.locator(".mx-pin")).toHaveCount(5);
  await expect(pin("D1")).toBeVisible();
  await d.getByRole("button", { name: "Next: Declared sources" }).click();
  await expect(pin("S1")).toHaveCount(0);
  await expect(pin("S5")).toHaveAccessibleName(/Challenged/);
  await expect(d.locator(".mx-item")).toHaveCount(2);
  await pin("S5").focus();
  await expect(d.locator('.mx-item[data-highlight="yes"]')).toContainText(
    "Evidence src4",
  );
  await page.keyboard.press("Enter");
  await expect(d.locator(".mx-full-record")).toHaveText("Evidence src4");
  await expect(d.getByText(/This record is disputed/)).toBeVisible();
  await d.getByRole("button", { name: "Back" }).click();
  await pin("D1").click();
  await expect(d.locator(".mx-full-record")).toHaveText("Evidence later");
  await expect(pin("S1")).toHaveAccessibleName(/Declared source/);
  await d.getByRole("button", { name: "Close" }).click();
  await expect(query).toHaveValue("Lin");
  await expect(entry).toBeFocused();
  await expect(page.locator(".mx-list .mx-item")).toHaveCount(1);
  await expect(page.locator("canvas")).toHaveCount(1);
});

test("task tour stays local, restores focus and opens ownership only on request", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 812 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await open(page, evidenceGraph);
  const requests = [];
  await page.route("**/dashboard/**", (route) => {
    requests.push(new URL(route.request().url()).pathname);
    return route.fulfill({ status: 403 });
  });
  const start = page.getByRole("button", { name: "Quick tour" });
  const dialog = page.getByRole("dialog");
  await start.click();
  for (const title of [
    "Choose a memory",
    "Follow the evidence",
    "Check who filed it",
    "Trace responsibility",
    "Explore time",
    "Narrow the view",
    "Find the conversation",
    "Plan a task",
    "Connect an agent",
    "Share with another network",
  ]) {
    await expect(dialog.getByRole("heading")).toHaveText(title);
    const card = await dialog.locator(".mx-coach").boundingBox();
    expect(card.x + card.width).toBeLessThanOrEqual(390);
    expect(card.y + card.height).toBeLessThanOrEqual(812);
    await page.keyboard.press("ArrowRight");
  }
  await dialog.getByText("Done").click();
  await expect(start).toBeFocused();
  expect(requests).toEqual([]);
  await start.click();
  for (let n = 0; n < 4; n++) await page.keyboard.press("ArrowRight");
  await page.keyboard.press("ArrowLeft");
  await dialog.getByText("Inspect ownership").click();
  await expect
    .poll(() => requests)
    .toEqual([`/v1/dashboard/tasks/${taskId}/ownership`]);
});
test("tour respects a filtered historical selection", async ({ page }) => {
  await open(page);
  const search = page.getByRole("searchbox");
  await search.fill("missing");
  await page.getByText("Quick tour").click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toContainText("Find a record");
  await page.keyboard.press("Escape");
  await expect(page.locator(".mx-tour")).toHaveCount(0);
  await search.fill("Atlas");
  await openTimeline(page);
  await page.getByRole("slider").fill("0");
  await page.getByRole("button", { name: "Quick tour" }).click();
  await expect(dialog).toContainText("Choose a memory");
  await dialog.getByText("Next").click();
  await expect(dialog).toContainText("Check who filed it");
  await dialog.getByText("Next").click();
  await expect(dialog).toContainText("Return to the present");
  await dialog.getByText("Next").click();
  await expect(dialog).toContainText("4 of 6");
  await dialog.getByText("Focus search").click();
  await expect(search).toBeFocused();
  await expect(search).toHaveValue("Atlas");
  await expect(page.getByRole("slider")).toHaveValue("0");
});
test("empty partial snapshot tour leads to setup without assuming an empty ledger", async ({
  page,
}) => {
  await open(page, { nodes: [], edges: [], continuation_required: true });
  await expect(page.locator("aside")).toContainText(
    "No committed memories loaded",
  );
  await page.getByText("Quick tour").click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toContainText("partial result");
  for (let n = 0; n < 4; n++) await dialog.getByText("Next").click();
  await dialog.getByRole("button", { name: "Open setup" }).click();
  await page.waitForFunction(() => window.setupRequested);
});

test("filing steps keep ties together and playback pauses for manual navigation and hidden tabs", async ({ page }) => {
  await page.setViewportSize({ width: 350, height: 730 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  const sample = structuredClone(graph);
  sample.nodes[2].created_at = sample.nodes[1].created_at;
  await open(page, sample);
  await page.clock.install();
  await openTimeline(page);
  const time = page.locator(".mx-time");
  const earlier = time.getByLabel("Previous filing time");
  const later = time.getByLabel("Next filing time");
  const slider = time.getByRole("slider");
  const play = time.getByRole("button", { name: "Play", exact: true });
  const visible = page.locator(".mx-list button.mx-item");
  await expect(later).toBeDisabled();
  await earlier.press("Enter");
  await expect(visible).toHaveCount(3);
  await expect(time).toContainText("Step 2 of 3");
  await earlier.press("Enter");
  await expect(visible).toHaveCount(1);
  await expect(earlier).toBeFocused();
  await expect(earlier).toBeDisabled();
  await later.press("Space");
  await expect(slider).toHaveValue("1");
  await later.press("Enter");
  await expect(later).toBeFocused();
  await expect(visible).toHaveCount(4);
  await time.getByLabel("Playback speed").selectOption("2");
  await play.click();
  await page.clock.runFor(680);
  await expect(slider).toHaveValue("1");
  await page.locator("canvas").press("ArrowRight");
  await page.clock.runFor(1400);
  await expect(play).toBeVisible();
  await expect(slider).toHaveValue("1");
  await play.click();
  await page.evaluate(() => {
    Object.defineProperty(document, "hidden", { configurable: true, value: true });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await page.clock.runFor(1500);
  await page.evaluate(() => {
    delete document.hidden;
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await page.clock.runFor(1500);
  await expect(play).toBeVisible();
  await expect(slider).toHaveValue("1");
  expect(await time.evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
});

test("tour holds playback steady and resumes on Escape", async ({ page }) => {
  await open(page);
  await page.clock.install();
  await openTimeline(page);
  await page.getByRole("button", { name: "Play", exact: true }).click();
  await page.getByText("Quick tour").click();
  await expect(page.getByRole("dialog")).toBeVisible();
  await page.clock.runFor(4000);
  await expect(page.locator('input[type="range"]')).toHaveValue("0");
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await page.clock.runFor(1600);
  await expect(page.getByRole("slider")).toHaveValue("1");
});

test("local tool review keeps partial saves distinct from lost and mismatched receipts", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 680 });
  await liveShell(page, (r) => r.fulfill({ json: graph }));
  let calls = 0;
  const file = { path: "/example/.cursor/mcp.json", action: "created" };
  const replies = [
    {
      ok: true,
      provider: "codex",
      files: [{ ...file, path: "wrong-project" }],
    },
    { ok: true, provider: "cursor", files: [] },
    { ok: true, provider: "cursor", files: [{ ...file, action: "unknown" }] },
    {
      ok: false,
      provider: "cursor",
      files: [file],
      error: "Cannot finish setup",
    },
    null,
    {
      ok: true,
      provider: "cursor",
      files: [{ ...file, path: "/example/.codex/config.toml" }],
    },
    { ok: true, provider: "cursor", files: [file] },
  ];
  await page.route("**/connect/cursor", (r) => {
    const json = replies[calls++];
    return json ? r.fulfill({ json }) : r.abort();
  });
  await page
    .getByRole("button", { name: "Connect agent", exact: true })
    .click();
  const d = page.getByRole("dialog", { name: "Connect an AI tool" });
  const button = (name) => d.getByRole("button", { name });
  await button(/On this computer/).click();
  await button(/Cursor/).press("Enter");
  await expect(d.getByRole("heading", { name: "Set up Cursor" })).toBeFocused();
  await expect(d).toContainText(".cursor/mcp.json");
  await button(/Back to tools/).press("Enter");
  await expect(button(/Cursor/)).toBeFocused();
  await button(/Cursor/).press("Enter");
  await page.keyboard.press("Tab");
  await expect(d.getByLabel("Project folder")).toBeFocused();
  await d.getByLabel("Project folder").fill("/example");
  expect(calls).toBe(0);
  for (let i = 0; i < replies.length; i++) {
    await button(/^Connect Cursor$/).click();
    const receipt = d.locator(".setup-receipt");
    await expect(receipt).toBeFocused();
    await expect(receipt).toBeInViewport();
    expect(calls).toBe(i + 1);
    if (i === 3) {
      await expect(receipt).toContainText("Some files changed");
      await expect(receipt).toContainText(file.path);
      await expect(d.getByRole("alert")).toContainText("Cannot finish setup");
    } else if (i === replies.length - 1) {
      await expect(receipt).toContainText("Configuration saved");
      await expect(button("Check agent activity")).toBeVisible();
      await expect(receipt).toContainText("sage_inception");
      await button("Review pending registrations").press("Enter");
      await expect(
        d.getByRole("region", { name: "Pending registrations" }),
      ).toBeVisible();
      expect(calls).toBe(i + 1);
      break;
    } else {
      await expect(d.getByRole("alert")).toContainText("could not confirm");
      await expect(d).not.toContainText("wrong-project");
    }
    await expect(d).not.toContainText("Configuration saved");
    await expect(button("Check agent activity")).toHaveCount(0);
    await expect(button("Review pending registrations")).toHaveCount(0);
  }
});

test("Home to guided setup keeps the filtered explorer mounted through cancellation, denial and local configuration", async ({
  page,
}) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.addInitScript(() =>
    localStorage.setItem("sage-help-dismissed", "1"),
  );
  const writes = [],
    errors = [];
  let snapshot = graph;
  let denied = true,
    loads = 0;
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/*", (route) => {
    const request = route.request();
    const { pathname } = new URL(request.url());
    if (pathname.startsWith("/ui/"))
      return route.fulfill({
        path: "web/static/" + (pathname.slice(4) || "index.html"),
      });
    if (pathname.endsWith("/auth/check"))
      return route.fulfill({
        json: { auth_required: true, authenticated: true },
      });
    if (pathname.endsWith("/memory/graph"))
      return route.fulfill({ json: snapshot });
    if (pathname.endsWith("/network/agents")) {
      loads++;
      return denied
        ? route.fulfill({ status: 403, json: { error: "Denied" } })
        : route.fulfill({ json: { agents: [] } });
    }
    if (pathname.includes("/connect/") && request.method() === "POST") {
      writes.push([pathname, request.postDataJSON()]);
      return route.fulfill({
        json: {
          ok: true,
          provider: "claude-code",
          files: [{ path: "/example/project/.mcp.json", action: "merged" }],
        },
      });
    }
    return route.fulfill({ json: { completed: true, done: true } });
  });
  const button = (name) => page.getByRole("button", { name, exact: true });
  await page.goto("http://explorer.test/ui/#/brain");
  await button("Memory explorer").click();
  const search = page.getByRole("searchbox", {
    name: "Search loaded memories",
  });
  await search.fill("Atlas");
  await page.locator(".mx-list").getByText("First observation").click();
  const initial = loads;
  await button("Quick tour").click();
  const tour = page.locator(".mx-tour");
  const action = tour.getByRole("button", { name: "Open setup" });
  for (let i = 0; i < 15 && !await action.isVisible(); i++)
    await page.keyboard.press("ArrowRight");
  await expect(tour.getByRole("heading")).toHaveText("Connect an agent");
  await action.click();
  const setup = page.getByRole("dialog", { name: "Connect an AI tool" });
  await expect(setup).toBeFocused();
  await expect(page).toHaveURL(/#\/explore$/);
  await page.keyboard.press("Tab");
  await expect(setup.getByRole("button", { name: "Lock CEREBRUM" })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(button("Close AI tool setup")).toBeFocused();
  await page.keyboard.press("Tab");
  await page.keyboard.press("Enter");
  await expect(button("← Back")).toBeFocused();
  await setup.getByRole("button", { name: /Claude Code/ }).click();
  await expect(button("Connect Claude Code")).toBeDisabled();
  await page.keyboard.press("Escape");
  await expect(button("Connect agent")).toBeFocused();
  await expect(search).toHaveValue("Atlas");
  await expect(page.locator("aside blockquote")).toHaveText(
    "First observation",
  );
  expect(loads).toBe(initial);
  await page.setViewportSize({ width: 390, height: 812 });
  await button("Connect agent").click();
  await setup.getByRole("button", { name: /Tool on another computer/ }).click();
  await expect(setup.getByRole("alert")).toContainText("Couldn’t load agents");
  denied = false;
  await button("Try again").click();
  await expect(
    setup.getByText("Which tool on the other computer?"),
  ).toBeVisible();
  await expect(setup.getByRole("alert")).toHaveCount(0);
  expect(loads).toBe(initial + 2);
  await button("← Back").click();
  await setup.getByRole("button", { name: /On this computer/ }).click();
  await setup.getByRole("button", { name: /Claude Code/ }).click();
  await setup.getByLabel("Project folder").fill("/example/project");
  expect(writes).toEqual([]);
  await button("Connect Claude Code").click();
  await expect(setup.getByRole("status")).toContainText("Configuration saved");
  await expect(button("Configuration saved")).toBeDisabled();
  expect(await setup.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  expect(writes).toEqual([
    ["/v1/dashboard/connect/claude-code", { path: "/example/project" }],
  ]);
  await button("Done").click();
  await expect(search).toHaveValue("Atlas");
  // A separate ledger event, never inferred from a successful config write.
  snapshot = {
    ...graph,
    nodes: [
      ...graph.nodes,
      {
        ...graph.nodes[0],
        id: "4",
        agent: "Cedar",
        created_at: "2026-01-05T00:00:00Z",
        content: "Project review complete",
      },
    ],
  };
  await page
    .locator(".memory-explorer")
    .getByText("Refresh", { exact: true })
    .click();
  await expect(search).toHaveValue("Atlas");
  await search.clear();
  await page.locator(".mx-list").getByText("Project review complete").click();
  await expect(page.locator("aside dl")).toContainText("Cedar");
  expect(errors).toEqual([]);
});

const libraryTask = {
  memory_id: taskId,
  domain_tag: "Design",
  content: "Archived project review",
  status: "committed",
  memory_type: "task",
  submitting_agent: "Atlas",
  confidence_score: 0.82,
  created_at: "2025-04-01T00:00:00Z",
};
async function libraryShell(page) {
  await page.addInitScript(() => {
    localStorage.setItem("sage-help-dismissed", "1");
    // A real EventSource would reject the fallback JSON and reconnect
    // during unrelated actions. Drive interruptions explicitly instead.
    window.EventSource = class extends EventTarget {
      constructor() {
        super();
        window.feed = this;
      }
      close() {}
    };
  });
  await page.route("**/*", (route) => {
    const { pathname } = new URL(route.request().url());
    if (pathname.startsWith("/ui/"))
      return route.fulfill({
        path: "web/static/" + (pathname.slice(4) || "index.html"),
      });
    if (pathname.endsWith("/memory/graph"))
      return route.fulfill({ json: graph });
    return route.fulfill({
      json: {
        authenticated: true,
        auth_required: true,
        completed: true,
        done: true,
        agents: [],
        tags: [],
      },
    });
  });
}
test("library inspects exact off-map evidence and restores a fresh map", async ({
  page,
}) => {
  await libraryShell(page);
  let query;
  await page.route("**/memory/list?**", (route) => {
    query = Object.fromEntries(new URL(route.request().url()).searchParams);
    return route.fulfill({ json: { memories: [libraryTask] } });
  });
  await page.route(`**/memory/${taskId}/lineage`, (route) =>
    route.fulfill({
      json: {
        record: {
          id: taskId,
          author: "Atlas",
          domain: "Design",
          content: libraryTask.content,
          status: "committed",
          content_hash: "a".repeat(64),
        },
        chain_id: "local",
        signers: ["Reviewer"],
        sources: [],
        derivatives: [],
        child_window: 32,
      },
    }),
  );
  await page.route(`**/tasks/${taskId}/ownership*`, (route) =>
    route.fulfill({ json: { ...libraryTask, assignee: "Mira", notices: [] } }),
  );
  await page.route("**/dashboard/pipeline?**", (route) =>
    route.fulfill({
      json: {
        items: [
          {
            pipe_id: pipeId,
            payload: `Please check ${taskId}`,
            from_agent: "Lin",
            to_agent: "Atlas",
          },
        ],
      },
    }),
  );
  const button = (name) => page.getByRole("button", { name, exact: true });
  await page.goto("http://explorer.test/ui/#/explore");
  await page.getByRole("searchbox").fill("Archived");
  await page.getByRole("combobox", { name: "Domain" }).selectOption("Design");
  await button("Search library").click();
  await expect(page.locator(".memory-card")).toContainText("Filed by Atlas");
  expect(query).toMatchObject({
    q: "Archived",
    domain: "Design",
    status: "committed",
  });
  await button("Inspect details").click();
  const dialog = page.getByRole("dialog");
  for (const [action, value] of [
    ["View source trail", "Reviewer"],
    ["Task ownership", "Mira"],
    ["Find message references", "Lin"],
  ]) {
    await button(action).click();
    await expect(dialog).toContainText(value);
    await page.keyboard.press("Escape");
    await expect(button(action)).toBeFocused();
  }
  let cardReads = 0;
  await page.route(`**/tasks/${taskId}/ownership?card=true`, (route) => {
    cardReads++;
    return route.fulfill({
      json: {
        ...libraryTask,
        assignee: "Mira",
        notices: [],
        task_status: "in_progress",
      },
    });
  });
  await button("Task ownership").click();
  await button("Open board card").click();
  const card = dialog.locator(".kanban-card");
  await expect(card).toContainText(libraryTask.content);
  expect(cardReads).toBe(1);
  await page.evaluate(() => window.feed.onerror());
  await expect(card).toHaveCount(0);
  await expect(dialog.getByRole("alert")).toContainText("interrupted");
  await expect(button("Check task again")).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(card).toContainText(libraryTask.content);
  expect(cardReads).toBe(2);
  await button("Close").click();
  await expect(button("Collapse details")).toBeVisible();
  await button("Back to map").click();
  await expect(page.getByRole("searchbox")).toHaveValue("Archived");
  await expect(page.getByRole("combobox", { name: "Domain" })).toHaveValue(
    "Design",
  );
  await expect(page.locator("aside")).toContainText("No matching memories");
});
test("library restarts an expired search with the same filters and no old selections", async ({
  page,
}) => {
  await libraryShell(page);
  const searches = [];
  await page.route("**/memory/list?**", (route) => {
    const params = new URL(route.request().url()).searchParams;
    if (!params.get("q")) return route.fulfill({ json: { memories: [] } });
    if (params.has("cursor"))
      return route.fulfill({
        status: 400,
        json: { error: "invalid or stale memory-search continuation" },
      });
    searches.push(params.toString());
    return route.fulfill({
      json: {
        memories: [
          {
            ...libraryTask,
            content: searches.length === 1 ? "Old budget" : "Updated budget",
          },
        ],
        next_cursor: "next",
      },
    });
  });
  await page.goto("http://explorer.test/ui/#/search");
  await page.getByLabel("Search memory library").fill("budget");
  await expect(page.locator(".memory-card")).toContainText("Old budget");
  await page.getByLabel("Select all loaded results").check();
  await page.getByText("Load more matches").press("Enter");
  await expect(page.getByRole("alert")).toContainText(
    "Retry from the first page",
  );
  await expect(page.locator(".memory-card")).toHaveCount(0);
  const retry = page.getByRole("button", { name: "Retry", exact: true });
  await expect(retry).toBeFocused();
  await retry.press("Enter");
  await expect(page.locator(".memory-card")).toContainText("Updated budget");
  await expect(page.getByLabel("Select all loaded results")).not.toBeChecked();
  expect(searches).toEqual([searches[0], searches[0]]);
});

test("library discards late pages and clears selections after denial", async ({
  page,
}) => {
  await libraryShell(page);
  let release;
  const gate = new Promise((resolve) => (release = resolve));
  await page.route("**/memory/list?**", async (route) => {
    const params = new URL(route.request().url()).searchParams;
    if (params.get("cursor") === "first") {
      await gate;
      return route.fulfill({
        json: {
          memories: [
            { ...libraryTask, memory_id: "old", content: "Obsolete result" },
          ],
        },
      });
    }
    if (params.has("cursor"))
      return route.fulfill({ status: 403, json: { error: "Access changed" } });
    const q = params.get("q");
    return route.fulfill({
      json: {
        memories: [{ ...libraryTask, content: q || "First batch" }],
        next_cursor: q ? "second" : "first",
      },
    });
  });
  await page.goto("http://explorer.test/ui/#/search");
  const pending = page.waitForRequest(/cursor=first/);
  await page.getByText("Load more memories").click();
  await pending;
  await page.getByLabel("Search memory library").fill("New topic");
  const card = page.locator(".memory-card");
  await expect(card).toContainText("New topic");
  const late = page.waitForResponse(/cursor=first/);
  release();
  await late;
  await page.getByLabel("Select all loaded results").check();
  await expect(page.getByText("1 selected")).toBeVisible();
  await expect(card).toHaveCount(1);
  await page.getByText("Load more matches").click();
  await expect(page.getByRole("alert")).toContainText("Access changed");
  await expect(card).toHaveCount(0);
  await expect(page.getByText("1 selected")).toHaveCount(0);
  await expect(page.getByText("Load more matches")).toHaveCount(0);
});

test("ownership keeps an earlier closer distinct from the new assignee and rejects inconsistent changes", async ({
  page,
}) => {
  await open(page, evidenceGraph);
  const base = {
    version: 1,
    recorded_at: "2026-01-06T00:00:00Z",
    prior_pickup: "",
    next_pickup: "",
    prior_assignee: "Iris",
    next_assignee: "Iris",
    prior_status: "in_progress",
    next_status: "done",
  };
  const changes = [
    {
      ...base,
      sequence: "9007199254740994",
      operation: "assignment",
      prior_assignee: "",
      next_assignee: "Mira",
      prior_status: "planned",
      next_status: "in_progress",
      version: 3,
    },
    {
      ...base,
      sequence: "9007199254740993",
      operation: "board_status",
      prior_status: "done",
      next_status: "planned",
      next_assignee: "",
      version: 2,
    },
    {
      ...base,
      sequence: "9007199254740992",
      operation: "agent_status",
      actor: "Iris",
      version: 2,
    },
  ];
  await page.route(`**/tasks/${taskId}/ownership`, (route) =>
    route.fulfill({
      json: {
        memory_id: taskId,
        domain_tag: "Design",
        submitting_agent: "Lin",
        assignee: "Mira",
        task_status: "in_progress",
        notices: [],
        changes,
        changes_truncated: true,
      },
    }),
  );
  await page.getByText("Task ownership", { exact: true }).click();
  const dialog = page.getByRole("dialog");
  await expect(dialog.locator(".mx-changes strong")).toHaveText([
    "Assigned on the board",
    "Reopened on the board",
    "Completed by Iris",
  ]);
  await expect(dialog).toContainText("Unassigned → Mira");
  await expect(dialog.getByText("Older changes")).toBeEnabled();
  await expect(dialog).not.toContainText("Completed by Mira");
  changes[2].actor = "Mira";
  await dialog.getByText("Refresh records").click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog.locator(".mx-changes")).toHaveCount(0);
});

test("older message search keeps references and query local, bounds lookups and rechecks access", async ({
  page,
}) => {
  await open(page, evidenceGraph);
  await mapFiling(page);
  const requests = [];
  let denied = false;
  await page.route("**/dashboard/pipeline?**", (route) => {
    const params = new URL(route.request().url()).searchParams;
    requests.push(Object.fromEntries(params));
    if (denied) return route.fulfill({ status: 403 });
    const n = Number(params.get("cursor") || 0);
    return route.fulfill({
      json: {
        items: [
          {
            pipe_id: `pipe-${n}`,
            from_name: `Sender ${n}`,
            payload: n === 2 ? "unrelated" : taskId,
            result: n === 2 || n === 6 ? "private keyword" : "no match",
          },
        ],
        has_more: n < 7,
        next_cursor: n < 7 ? String(n + 1) : "",
      },
    });
  });
  await page.getByText("Find message references").click();
  const dialog = page.getByRole("dialog");
  const search = dialog.getByRole("searchbox");
  await search.fill("private keyword");
  const older = dialog.getByRole("button", { name: "Search older messages" });
  await older.click();
  await expect(dialog.getByRole("status")).toContainText("Checked 4 messages");
  await expect(dialog.locator("summary")).toHaveCount(0);
  expect(requests).toHaveLength(5);
  await older.click();
  await expect(dialog.locator("summary")).toContainText("Sender 6");
  await expect(search).toHaveValue("private keyword");
  await expect(dialog.getByRole("checkbox")).toBeChecked();
  await dialog.locator("summary").click();
  await expect(dialog).toContainText("Message or reply mentions memory ID");
  expect(requests[0]).toEqual({ history: "1", limit: "100" });
  for (let i = 1; i <= 6; i++)
    expect(requests[i]).toEqual({
      history: "1",
      limit: "25",
      cursor: String(i),
    });
  denied = true;
  await dialog.getByRole("button", { name: "Previous page" }).click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText("Sender 6");
  await expect(dialog).not.toContainText("private keyword");
  expect(requests.at(-1).cursor).toBe("4");
});

test("keyboard follows directed paths and rewinding hides future evidence", async ({
  page,
}) => {
  await open(page);
  const follow = page.getByText("Follow thread");
  await follow.click();
  const active = page.locator(".mx-strip [aria-pressed=true]");
  await active.press("Home");
  await expect(active).toBeFocused();
  await expect(active).toContainText("First observation");
  await page.getByText("Path from start · 2 links").click();
  const path = page.locator(".mx-path");
  await expect(path.locator("li small")).toHaveText([
    "↓ Parent record · Legacy link",
    "↓ Supported by",
  ]);
  await expect(path).not.toContainText("Unrelated");
  await openTimeline(page);
  await page.getByRole("slider").fill("0");
  await expect(path).toHaveCount(0);
  await expect(page.locator("aside")).toContainText("full path isn’t visible");
  await expect(page.locator(".mx-thread")).not.toContainText("Lin");
  await page.getByText("Exit thread").click();
  await expect(follow).toBeFocused();
  await expect(page.locator("blockquote")).toContainText("Decision");
  await expect(page.getByText("All creation dates")).toBeVisible();
});
test("thread steps check the exact source without leaving the selected memory", async ({ page }) => {
  await page.setViewportSize({ width: 350, height: 800 });
  const snapshot = structuredClone(graph);
  for (const entry of snapshot.nodes) entry.agent_label = "Reviewer";
  await open(page, snapshot);
  let allowed = true;
  const reads = [];
  await page.route("**/dashboard/memory/*/lineage", (route) => {
    reads.push(new URL(route.request().url()).pathname);
    return allowed ? route.fulfill({ json: {
      chain_id: "local",
      record: {
        id: "1", author: "Mira", domain: "Design", status: "committed",
        content: "Complete review from Mira", content_hash: "c".repeat(64),
        created_at: snapshot.nodes[1].created_at,
      },
      sources: [], derivatives: [], signers: [],
    } }) : route.fulfill({ status: 403 });
  });
  await page.getByText("Follow thread").click();
  await page.locator(".mx-strip [aria-pressed=true]").press("Home");
  const path = page.locator(".mx-path");
  await path.locator("summary").click();
  const authors = path.locator(".mx-path-author");
  await expect(authors).toHaveCount(3);
  for (const [i, id] of ["Lin", "Mira", "Atlas"].entries()) {
    await expect(authors.nth(i)).toContainText("Agent ID · " + id);
    await expect(authors.nth(i)).toContainText("2026");
  }
  expect(await path.evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
  const check = path.getByRole("button", { name: "Check source for step 2 · Reviewer" });
  const dialog = page.getByRole("dialog", { name: "Source trail" });
  for (const granted of [true, false]) {
    allowed = granted;
    await check.press("Enter");
    if (granted) await expect(dialog).toContainText("Complete review from Mira");
    else {
      await expect(dialog.getByRole("alert")).toBeVisible();
      await expect(dialog).not.toContainText("Complete review from Mira");
    }
    await page.keyboard.press("Escape");
    await expect(check).toBeFocused();
    await expect(page.locator("aside blockquote")).toHaveText("First observation");
  }
  expect(reads).toEqual(Array(2).fill("/v1/dashboard/memory/1/lineage"));
  await path.getByRole("button", { name: "Independent review" }).press("Enter");
  await expect(page.locator("aside")).toBeFocused();
  await expect(page.locator("aside blockquote")).toHaveText("Independent review");
});

test("thread names stay tied to filing IDs and disappear on lost directory access", async ({ page }) => {
  // A Mac without an internet connection can still reach its local SAGE.
  await page.addInitScript(() => Object.defineProperty(navigator, "onLine", { value: false }));
  await open(page);
  let reads = 0;
  await page.route("**/pipeline/recipients", route => {
    reads++;
    return route.fulfill({ json: { agents: [
      { agent_id: "Atlas", name: "Review desk", provider: "local" },
      { agent_id: "Mira", name: "Review desk", provider: "local" },
      { agent_id: "Lin", name: "CEREBRUM Root", provider: "local" },
      { agent_id: "other", name: "Unrelated person", provider: "local" },
    ] } });
  });
  await page.getByText("Follow thread").click();
  const picker = page.getByLabel("Browse thread by contributor");
  await expect(picker).toContainText("Review desk · Mira");
  await expect(picker).toContainText("Review desk · Atlas");
  await expect(page.locator(".memory-explorer")).not.toContainText(/Unrelated person|CEREBRUM Root/);
  await picker.selectOption("Mira");
  await expect(page.locator("aside dl").first()).toContainText("Review desk");
  await expect(page.locator("aside dl small").first()).toHaveText("Mira");
  await page.getByText("2D links", { exact: true }).click();
  await expect(page.locator(".mx-hub")).toContainText("Review desk · Mira");
  await page.evaluate(() => window.dispatchEvent(new Event("offline")));
  await expect(page.locator(".memory-explorer")).not.toContainText("Review desk");
  await expect(picker).toHaveValue("Mira");
  await expect(page.locator(".mx-hub")).toContainText("Mira");
  await expect(page.locator("aside blockquote")).toHaveText("Independent review");
  expect(reads).toBe(1);
  await page.evaluate(() => window.dispatchEvent(new Event("pageshow")));
  await expect(picker).toContainText("Review desk · Mira");
  await expect(picker).toHaveValue("Mira");
  expect(reads).toBe(2);
});

test("directory rechecks update a thread name without changing authorship or replacing the selection", async ({ page }) => {
  await page.clock.install();
  await open(page);
  let name = "Research reviewer";
  await page.route("**/pipeline/recipients", route =>
    route.fulfill({ json: { agents: name ? [{ agent_id: "Mira", name, provider: "local" }] : [] } }),
  );
  await page.getByText("Follow thread").click();
  const picker = page.getByLabel("Browse thread by contributor");
  await expect(picker).toContainText("Research reviewer · Mira");
  await picker.selectOption("Mira");
  const path = page.locator(".mx-path");
  await path.locator("summary").click();
  name = "New reviewer";
  await page.clock.fastForward(15500);
  await expect(path).toContainText("New reviewer");
  await expect(path).toContainText("Agent ID · Mira");
  await expect(page.locator(".memory-explorer")).not.toContainText("Research reviewer");
  await expect(path.locator("summary")).toBeFocused();
  name = "";
  await page.clock.fastForward(15500);
  await expect(page.locator(".memory-explorer")).not.toContainText("New reviewer");
  await expect(path).toContainText("Filed by Mira");
  await expect(picker).toHaveValue("Mira");
  await expect(page.locator("aside blockquote")).toHaveText("Independent review");
});

test("a thread discards a pending rename on disconnect and rechecks when connected", async ({ page }) => {
  const send = await liveShell(page, route => route.fulfill({ json: graph }));
  await page.evaluate(() => window.feed.onopen());
  let reads = 0, release;
  const pending = new Promise(resolve => { release = resolve; });
  await page.route("**/pipeline/recipients", async route => {
    const request = ++reads;
    if (request === 2) await pending;
    const name = ["Original desk", "Stale desk", "Current desk"][request - 1];
    await route.fulfill({ json: { agents: [{ agent_id: "Mira", name, provider: "local" }] } });
  });
  await page.getByText("Follow thread").click();
  const picker = page.getByLabel("Browse thread by contributor");
  await expect(picker).toContainText("Original desk");
  await picker.selectOption("Mira");
  await send("agent", "agent", "agent");
  await expect.poll(() => reads).toBe(2);
  await expect(picker).not.toContainText("Original desk");
  await page.evaluate(() => window.feed.onerror());
  release();
  await page.evaluate(() => window.feed.onopen());
  await expect(picker).toContainText("Current desk · Mira");
  await expect(picker).toHaveValue("Mira");
  await expect(page.locator(".memory-explorer")).not.toContainText(/Event payload|Stale desk/);
});

test("contributor navigation keeps identities distinct, retains bridges and restores the entry date", async ({
  page,
}) => {
  await page.setViewportSize({ width: 350, height: 800 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  const snapshot = structuredClone(graph);
  for (const n of snapshot.nodes) n.agent_label = "Reviewer";
  snapshot.edges.push({ source: "1", target: "2", type: "refines" });
  await open(page, snapshot);
  await openTimeline(page);
  const slider = page.getByRole("slider");
  await slider.fill("2");
  await page.getByText("Follow thread").click();
  const picker = page.getByLabel("Browse thread by contributor");
  await expect(picker.locator("option")).toHaveCount(3);
  await picker.selectOption("Mira");
  await expect(page.locator("blockquote")).toHaveText("Independent review");
  await picker.selectOption("Atlas");
  await page.getByLabel("Next thread record").click();
  await expect(page.locator("blockquote")).toHaveText("Unrelated note");
  await page.getByLabel("Previous thread record").click();
  await expect(page.locator(".mx-path")).toContainText("Independent review");
  await expect(page.locator(".mx-path")).toContainText("Choose Latest");
  await expect(page.locator(".mx-path button[aria-label^='Check source']")).toHaveCount(0);
  await expect(page.locator(".mx-strip button")).toHaveCount(2);
  await expect(page.locator(".mx-list button")).toHaveCount(3);
  await expect(page.getByText("Exit thread")).toBeInViewport();
  await page.getByText("Latest", { exact: true }).click();
  await page.getByText("Exit thread").click();
  await expect(slider).toHaveValue("2");
  await expect(page.locator("blockquote")).toHaveText("Unrelated note");
});

test("2D view traverses visible links by keyboard and preserves the rotated 3D camera", async ({
  page,
}) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await open(page);
  const canvas = page.locator("canvas");
  const pixels = () => canvas.evaluate((el) => el.toDataURL());
  // A pending ResizeObserver paint also advances framesDrawn. Require
  // a visible rotation before using the frame as the return reference.
  const before = await pixels();
  await canvas.press("ArrowRight");
  await expect.poll(async () => (await pixels()) !== before).toBe(true);
  const rotated = await pixels();
  await page.getByText("2D links", { exact: true }).click();
  await expect(canvas).toBeHidden();
  const links = page.locator(".mx-diagram button");
  await expect(links).toHaveCount(1);
  await expect(links).toContainText("Parent record");
  await links.press("Enter");
  await expect(page.locator(".mx-hub")).toBeFocused();
  await expect(page.locator(".mx-hub")).toContainText("Independent review");
  await expect(links).toHaveCount(2);
  await links.filter({ hasText: "Child record" }).click();
  await page.getByText("3D brain", { exact: true }).click();
  await expect(canvas).toBeVisible();
  await expect.poll(async () => (await pixels()) === rotated).toBe(true);
  await page.getByText("2D links", { exact: true }).click();
  await page.getByText("Follow thread").click();
  await openTimeline(page);
  await page.getByRole("slider").fill("0");
  await expect(page.locator(".mx-diagram")).toContainText("No recorded links");
  await expect(page.locator(".mx-diagram")).not.toContainText(
    "Independent review",
  );
});
test("retrying a failed brain keeps the selection and restores keyboard control", async ({
  page,
}) => {
  await open(page, graph, { missingSurface: true });
  const retry = page.getByRole("button", { name: "Retry map" });
  await page
    .locator(".mx-list button")
    .filter({ hasText: "Independent review" })
    .click();
  await expect(page.locator("blockquote")).toHaveText("Independent review");
  await page.route("**/assets/brain.obj", (r) =>
    r.fulfill({ path: "web/static/assets/brain.obj" }),
  );
  await retry.press("Enter");
  await page.waitForFunction(() => window.framesDrawn > 0);
  await expect(page.locator(".mx-map canvas")).toBeFocused();
  await expect(page.locator("blockquote")).toHaveText("Independent review");
  await expect(retry).toHaveCount(0);
});

test("a stalled map retry times out without pulling focus from search", async ({
  page,
}) => {
  await open(page, graph, { missingSurface: true });
  const retry = page.getByRole("button", { name: "Retry map" });
  const pending = Promise.withResolvers();
  await page.route("**/assets/brain.obj", async (r) => {
    await pending.promise;
    await r.abort();
  });
  try {
    await retry.click();
    await expect(page.getByText("Preparing map…")).toBeVisible();
    const search = page.getByLabel("Search loaded memories");
    await search.fill("Independent");
    await expect(retry).toBeVisible({ timeout: 15000 });
    await expect(search).toBeFocused();
    await expect(page.locator("blockquote")).toHaveText("Independent review");
  } finally {
    pending.resolve();
  }
});

test("2D links work without the brain asset and clear on denial", async ({
  page,
}) => {
  await page.setViewportSize({ width: 350, height: 780 });
  const deny = await open(page, graph, { missingSurface: true });
  await page.getByText("2D links", { exact: true }).click();
  await page.locator(".mx-diagram button").click();
  await expect(page.locator("blockquote")).toHaveText("Independent review");
  expect(
    await page
      .locator(".mx-flat")
      .evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBe(true);
  await page.getByText("Quick tour").click();
  await expect(page.getByRole("dialog")).toContainText("Read each link");
  await page.keyboard.press("Escape");
  await page.getByRole("searchbox").fill("Mira");
  await expect(page.locator(".mx-diagram button")).toHaveCount(0);
  deny();
  await page.getByText("Refresh").click();
  await expect(page.getByRole("alert")).toBeVisible();
  await expect(page.locator(".mx-views")).toHaveCount(0);
});

test("hour counts follow UTC boundaries, keyboard multi-select, playback and thread restoration", async ({
  page,
}) => {
  const sample = structuredClone(graph);
  const times = [
    "2026-01-01T23:59:59Z",
    "2026-01-02T00:00:00Z",
    "2026-01-02T03:00:00Z",
    "2026-01-02T10:20:00+08:00",
  ];
  sample.nodes.forEach((n, i) => (n.created_at = times[i]));
  await open(page, sample);
  await openTimeline(page);
  await page.locator(".mx-hours summary").click();
  const bins = page.locator(".mx-bins button");
  const list = page.locator(".mx-list button");
  await expect(bins).toHaveCount(24);
  await expect(bins.nth(0)).toHaveAccessibleName(/00:00 UTC · 1 memory/);
  await expect(bins.nth(1)).toBeDisabled();
  await bins.nth(0).click();
  await bins.nth(0).press("ArrowRight");
  await expect(bins.nth(2)).toBeFocused();
  await page.keyboard.press("Space");
  await bins.nth(3).click();
  await expect(list).toHaveCount(3);
  await list.filter({ hasText: "Decision" }).click();
  await page.getByText("Follow thread").click();
  await expect(list).toHaveCount(2);
  await expect(page.locator(".mx-hour-picks button")).toHaveCount(2);
  await page
    .getByLabel("Activity date in UTC")
    .selectOption(String(Date.UTC(2026, 0, 1)));
  await bins.nth(23).click();
  await expect(list).toHaveCount(3);
  await page.getByRole("slider").fill("0");
  await expect(list).toHaveCount(1);
  await expect(page.locator("aside dl")).toContainText("UTC");
  await expect(page.locator(".mx-path")).toHaveCount(0);
  await page.getByText("Exit thread").click();
  await expect(list).toHaveCount(3);
  await expect(page.locator("blockquote")).toContainText("Decision");
  await expect(page.locator(".mx-hour-picks")).not.toContainText("23:00");
  await page.getByText("Clear hours").click();
  await expect(list).toHaveCount(4);
});
test("hour filters count tied times, exclude undated records and reset on search", async ({
  page,
}) => {
  await page.setViewportSize({ width: 350, height: 780 });
  const sample = structuredClone(graph);
  sample.nodes[0].created_at = sample.nodes[3].created_at;
  sample.nodes[2].created_at = null;
  await open(page, sample);
  await openTimeline(page);
  await page.locator(".mx-hours summary").click();
  await expect(page.locator(".mx-hours")).toContainText("1 undated");
  await page.getByRole("button", { name: /00:00 UTC · 2 memories/ }).click();
  await expect(page.locator(".mx-list button")).toHaveCount(2);
  await expect(page.getByRole("slider")).toBeDisabled();
  expect(
    await page
      .locator(".mx-hours")
      .evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBe(true);
  await page.getByRole("searchbox").fill("Unrelated");
  await expect(page.locator(".mx-hours")).toHaveCount(0);
  await expect(page.locator(".mx-time")).toContainText(
    "Creation times unavailable",
  );
  await expect(page.locator("blockquote")).toHaveText("Unrelated note");
});

async function liveShell(page, read) {
  await libraryShell(page);
  // The legacy brain also loads status=all while the hash router starts.
  await page.route("**/memory/graph?limit=250&status=committed", read);
  await page.goto("http://explorer.test/ui/#/explore");
  await expect(page.locator(".mx-list button")).toHaveCount(4);
  return (...names) =>
    page.evaluate((types) => {
      for (const type of types)
        window.feed.dispatchEvent(
          new MessageEvent(type, {
            data: JSON.stringify({ content: "Event payload is not evidence" }),
          }),
        );
    }, names);
}
test("live activity groups real notifications without rendering event content or inventing history", async ({ page }) => {
  await page.setViewportSize({ width: 350, height: 740 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  const send = await liveShell(page, r => r.fulfill({ json: graph }));
  await page.evaluate(() => window.feed.onopen());
  const feed = page.locator(".mx-live-feed");
  const log = feed.locator("ol");
  const toggle = feed.getByRole("button", { name: "Live activity", exact: true });
  await expect(toggle).toHaveAttribute("aria-expanded", "false");
  await expect(log).toBeHidden();
  await toggle.press("Enter");
  await expect(toggle).toHaveAttribute("aria-expanded", "true");
  await page.evaluate(() => {
    const emit = (type, data) => window.feed.dispatchEvent(new MessageEvent(type, { data: JSON.stringify(data) }));
    emit("remember", { memory_id: "private", content: "sensitive body" });
    emit("remember", { memory_id: "0", data: { full_content: "sensitive body" } });
    emit("recall", { content: "7 memories" });
    emit("pipeline_send", {
      content: "sensitive message",
      destination_chain_id: "south-secret",
      source_chain_id: "north-secret",
      delivered: true,
    });
    emit("governance", { data: { action: "propose", target_id: "sensitive name" } });
    emit("block", { data: { height: "9007199254740993", transactions: 1 } });
    emit("block", { data: { height: "sensitive name", transactions: 1 } });
  });
  await expect(log.locator("li")).toHaveCount(6);
  await expect(log.locator("li").first()).toContainText("Block minted · #9007199254740993 · 1 transaction");
  await expect(log).toContainText("Memory committed · Atlas");
  await expect(log).toContainText("Memory submitted");
  await expect(log).toContainText("7 results");
  await expect(log).toContainText("Proposal submitted");
  await expect(feed).not.toContainText(/sensitive|private|south-secret|north-secret|delivered/i);
  expect(await feed.evaluate(el => el.scrollWidth <= el.clientWidth + 1 && !el.getAnimations({subtree:true}).length)).toBe(true);
  await feed.getByLabel("Filter live activity").selectOption("Messages");
  await expect(log.locator("li")).toHaveCount(1);
  await feed.getByText("Pause display").press("Enter");
  const resume = feed.getByRole("button", { name: "Resume display", exact: true });
  await expect(resume).toBeFocused();
  await expect(feed.locator(".mx-live-toggle")).toHaveAccessibleName("Live activity · Display paused");
  await send("pipeline_complete");
  await expect(resume).toHaveAccessibleDescription("1 new notification");
  await send(...Array(104).fill("pipeline_complete"));
  await expect(resume).toHaveAccessibleDescription("105 new notifications · Latest 100 kept");
  await expect(resume).toBeFocused();
  expect(await feed.evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
  await expect(log).toContainText("Message queued");
  await resume.press("Enter");
  await expect(feed.getByRole("button", { name: "Pause display" })).toBeFocused();
  await expect(feed.locator(".mx-live-toggle")).toHaveAccessibleName("Live activity");
  await expect(log.locator("li")).toHaveCount(100);
  await expect(log).not.toContainText("Message queued");
  await send("access");
  await expect(log.locator("li")).toHaveCount(0);
  await feed.getByLabel("Filter live activity").selectOption("");
  await expect(log).toContainText("Access updated");
  await page.evaluate(() => window.feed.onerror());
  await expect(feed).toContainText("Activity offline");
  await expect(feed.locator(".mx-live-toggle")).toHaveAccessibleName("Activity offline");
  await expect(log.locator("li")).toHaveCount(0);
  await log.press("Escape");
  await expect(feed.locator(".mx-live-toggle")).toBeFocused();
  await expect(feed.locator(".mx-live-toggle")).toHaveAttribute("aria-expanded", "false");
  await expect(log).toBeHidden();
});

test("retrieval breakdown counts notices, holds the view and clears scope without exposing search terms", async ({page}) => {
  await page.setViewportSize({width:350,height:740});
  const send = await liveShell(page, r => r.fulfill({json:graph}));
  await page.evaluate(() => window.feed.onopen());
  const feed = page.locator(".mx-live-feed");
  await feed.getByRole("button",{name:"Live activity"}).press("Enter");
  await feed.getByLabel("Filter live activity").selectOption("Retrieval");
  const emit = (type,content) => page.evaluate(({type,content}) =>
    window.feed.dispatchEvent(new MessageEvent(type,{data:JSON.stringify({content,domain:"private topic",data:{query:"private search"}})})),{type,content});
  await emit("recall","7 memories");
  await emit("search","1 memories");
  await emit("hybrid","3 memories");
  await emit("search","private search");
  const methods = feed.getByRole("group",{name:"Retrieval method"});
  const keyword = methods.getByRole("button",{name:/Keyword search/});
  const rows = feed.locator("ol li");
  await expect(methods.locator("strong")).toHaveText(["1","2","1"]);
  await expect(feed).not.toContainText(/private topic|private search/);
  expect(await feed.evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
  await keyword.press("Enter");
  await expect(keyword).toBeFocused();
  await expect(rows).toHaveCount(2);
  await expect(rows.first()).toContainText("Count unavailable");
  await expect(rows.last()).toContainText("1 result");
  await feed.getByText("Pause display").click();
  await emit("search","2 memories");
  await expect(feed).toContainText("1 new notification");
  await expect(rows).toHaveCount(2);
  await expect(keyword.locator("strong")).toHaveText("2");
  await feed.getByText("Resume display").click();
  await expect(rows).toHaveCount(3);
  await expect(keyword.locator("strong")).toHaveText("3");
  await send("access");
  await expect(methods.locator("strong")).toHaveText(["0","0","0"]);
  await expect(keyword).toHaveAttribute("aria-pressed","false");
  await expect(rows).toHaveCount(0);
});

test("governance filter links peer proposals to their committed block without duplicating votes", async ({ page }) => {
  await liveShell(page, r => r.fulfill({ json: graph }));
  const id = "c".repeat(32);
  const reads = [];
  await page.route("**/dashboard/governance/proposals/**", route => {
    reads.push(new URL(route.request().url()).pathname);
    return route.fulfill({ json: { proposal: {
      proposal_id: id, status: "voting", operation: "remove_validator",
    } } });
  });
  await page.evaluate(id => {
    window.feed.onopen();
    function block(height, changes) {
      const data = { height, transactions: 12, block_time: "2026-12-01T00:00:00Z",
        block_hash: "D".repeat(64), proposal_changes: changes, more_proposal_changes: true };
      window.feed.dispatchEvent(new MessageEvent("block", { data: JSON.stringify({ data }) }));
    }
    const vote = { action: "vote", proposal_id: id, decision: "private" };
    block("54", Array(9).fill(vote));
    block("55", [{ action: "private", proposal_id: id }, { action: "cancel", proposal_id: "bad" }]);
    block("56", Array(8).fill(vote));
  }, id);
  const feed = page.locator(".mx-live-feed");
  await feed.locator(".mx-live-toggle").click();
  await feed.getByLabel("Filter live activity").selectOption("Governance");
  await expect(feed.locator("li")).toHaveCount(1);
  await expect(feed).toContainText("Block minted · #56");
  await expect(feed).toContainText("first eight proposal actions");
  expect(reads).toEqual([]);
  await feed.getByText("Proposal vote recorded · Check proposal status").press("Enter");
  await expect(feed).toContainText("Open for voting");
  await expect(feed).toContainText("Remove a validator");
  await expect(feed).not.toContainText("private");
  expect(reads).toEqual(["/v1/dashboard/governance/proposals/" + id]);
});

test("live proposal checks require a matching read and clear on access change", async ({ page }) => {
  await page.setViewportSize({ width: 350, height: 740 });
  const send = await liveShell(page, r => r.fulfill({ json: graph }));
  const id = "a".repeat(32);
  let reads = 0, release;
  const delayed = new Promise(resolve => { release = resolve; });
  await page.route("**/dashboard/governance/proposals/**", async route => {
    expect(route.request().method()).toBe("GET");
    expect(new URL(route.request().url()).pathname).toBe("/v1/dashboard/governance/proposals/" + id);
    const n = ++reads;
    if (n === 3) return route.fulfill({ status: 403, body: "private denial" });
    if (n === 4) await delayed;
    return route.fulfill({ json: { proposal: {
      proposal_id: n === 1 ? "b".repeat(32) : id, status: "rejected",
      operation: "private operation", reason: "private reason", executed_height: 777,
    } } });
  });
  await page.evaluate(id => {
    window.feed.onopen();
    for (const proposal_id of ["../wrong", id]) {
      window.feed.dispatchEvent(new MessageEvent("governance", {
        data: JSON.stringify({ data: { action: "vote", proposal_id, status: "executed" } }),
      }));
    }
  }, id);
  const feed = page.locator(".mx-live-feed");
  await feed.locator(".mx-live-toggle").click();
  await expect(feed.locator("li")).toHaveCount(2);
  const summary = feed.getByText("Check proposal status");
  await expect(summary).toHaveCount(1);
  expect(reads).toBe(0);
  await summary.press("Enter");
  await expect(feed).toContainText("Couldn’t verify");
  await expect(feed).not.toContainText(/Rejected|Executed|private/);
  const refresh = feed.getByRole("button", { name: "Refresh status" });
  await refresh.click();
  await expect(feed).toContainText("Rejected");
  await expect(feed).toContainText(id);
  await expect(feed).not.toContainText(/777|private/);
  expect(await feed.evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
  await refresh.click();
  await expect(feed).toContainText("Couldn’t verify");
  await expect(feed).not.toContainText(/Rejected|private/);
  await refresh.click();
  await expect.poll(() => reads).toBe(4);
  await expect(refresh).toBeFocused();
  await send("access");
  await expect(feed).toContainText("Access updated");
  release();
  await expect(feed.locator(".mx-live-toggle")).toBeFocused();
  await expect(summary).toHaveCount(0);
  await expect(feed).not.toContainText(/Rejected|private/);
});

test("live task ownership verifies an off-map card and withdraws changed or denied evidence", async ({ page }) => {
  const send = await liveShell(page, r => r.fulfill({ json: graph }));
  let reads = 0, denied = false;
  const card = {
    memory_id: taskId, domain_tag: "Design", submitting_agent: "Lin",
    task_status: "done", assignee: "Mira", task_picked_up_by: "Iris",
    notices: [{ version: 1, agent: "Mira" }], content: "[TASK] Verified handoff",
    created_at: "2026-01-01T00:00:00Z", provider: "codex",
  };
  await page.route(`**/dashboard/tasks/${taskId}/ownership?card=true`, route => {
    reads++;
    if (reads === 1) return route.fulfill({ status: 404 });
    return route.fulfill(denied ? { status: 403 } : { json: card });
  });
  await page.route("**/dashboard/pipeline?**", route => route.fulfill({
    json: { items: [
      { from_agent: "Iris", to_agent: "Mira", pipe_id: "pipe-one", payload: taskId, status: "pending" },
      { from_agent: "Elsewhere", to_agent: "Mira", pipe_id: "pipe-two", payload: taskId + "-extra", status: "pending" },
    ], has_more: false },
  }));
  await openTimeline(page);
  await page.getByRole("slider").fill("0");
  await page.evaluate(id => {
    window.feed.onopen();
    for (const memory_id of [id, undefined, "../other"])
      window.feed.dispatchEvent(new MessageEvent("task", {
        data: JSON.stringify({ memory_id, content: "untrusted event text", assignee: "Invented" }),
      }));
  }, taskId);
  const feed = page.locator(".mx-live-feed");
  await feed.locator(".mx-live-toggle").press("Enter");
  await feed.getByLabel("Filter live activity").selectOption("Tasks");
  await expect(feed.locator("li")).toHaveCount(3);
  const action = feed.getByRole("button", { name: /^View ownership/ });
  await expect(action).toHaveCount(1);
  await expect(feed).not.toContainText(taskId);
  expect(reads).toBe(0);
  await action.press("Enter");
  const dialog = page.getByRole("dialog", { name: "Task ownership" });
  await expect(dialog).toContainText("Checking ownership again");
  await expect(dialog).toContainText("Verified handoff");
  expect(reads).toBe(2);
  await dialog.getByText("Search task references").click();
  const messages = page.getByRole("dialog", { name: "Task messages" });
  await expect(messages.locator("summary")).toHaveCount(1);
  await expect(messages.locator("summary")).toContainText("Iris");
  await messages.getByText("Back to ownership").click();
  await expect(dialog).toContainText("Filed by Lin");
  await expect(dialog).toContainText("Mira");
  await expect(page.locator("body")).not.toContainText(/untrusted event text|Invented/);
  await dialog.getByText("Open board card").click();
  await expect(page.locator(".mx-board-card")).toContainText("Verified handoff");
  await page.getByText("Back to ownership").click();
  await expect(dialog).toContainText("Verified handoff");
  card.submitting_agent = "Changed";
  await dialog.getByText("Refresh records").click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText(/Verified handoff|Changed|Mira/);
  await page.keyboard.press("Escape");
  await expect(action).toBeFocused();
  card.memory_id = "wrong";
  await action.press("Enter");
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText("Verified handoff");
  denied = true;
  const before = reads;
  await dialog.getByRole("button", { name: "Try again" }).click();
  await expect.poll(() => reads).toBeGreaterThan(before);
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog.getByText("Open board card")).toHaveCount(0);
  await send("access");
  await expect(dialog).toHaveCount(0);
  await expect(action).toHaveCount(0);
});

test("live task checks stop on dismissal, disconnect, denial and persistent absence", async ({ page }) => {
  await page.clock.install();
  await liveShell(page, r => r.fulfill({ json: graph }));
  await page.clock.pauseAt(new Date(Date.now() + 500));
  let status = 404, reads = 0;
  await page.route(`**/dashboard/tasks/${taskId}/ownership?card=true`, route => {
    reads++;
    return route.fulfill({ status });
  });
  await page.evaluate(id => {
    window.feed.onopen();
    window.feed.dispatchEvent(new MessageEvent("task", { data: JSON.stringify({ memory_id: id }) }));
  }, taskId);
  await page.clock.fastForward(150);
  await page.locator(".mx-live-toggle").press("Enter");
  const view = page.getByRole("button", { name: /^View ownership/ });
  const dialog = page.getByRole("dialog", { name: "Task ownership" });
  await view.press("Enter");
  await expect(dialog).toContainText("Checking ownership again");
  await page.keyboard.press("Escape");
  await page.clock.fastForward(12000);
  await expect(dialog).toHaveCount(0);
  expect(reads).toBe(1);

  status = 403;
  await view.press("Enter");
  await expect(dialog.getByRole("alert")).toBeVisible();
  await page.clock.fastForward(12000);
  expect(reads).toBe(2);

  status = 404;
  const retry = dialog.getByRole("button", { name: "Try again" });
  await retry.click();
  await expect(dialog).toContainText("Checking ownership again");
  for (const [index, delay] of [1000, 2000, 4000].entries()) {
    const response = page.waitForResponse(r => r.url().includes("/ownership?card=true"));
    await page.clock.fastForward(delay);
    await response;
    expect(reads).toBe(4 + index);
  }
  await expect(dialog.getByRole("alert")).toBeVisible();
  await retry.click();
  await expect(dialog).toContainText("Checking ownership again");
  await page.evaluate(() => window.dispatchEvent(new Event("offline")));
  await expect(dialog.getByRole("alert")).toBeVisible();
  await page.clock.fastForward(12000);
  expect(reads).toBe(7);
});

test("live block details keep exact ledger time and hashes without inferring missing headers", async ({ page }) => {
  await page.setViewportSize({ width: 350, height: 760 });
  const send = await liveShell(page, r => r.fulfill({ json: graph }));
  await page.evaluate(() => window.feed.onopen());
  const feed = page.locator(".mx-live-feed");
  await feed.locator(".mx-live-toggle").press("Enter");
  await page.evaluate(() => {
    const emit = data => window.feed.dispatchEvent(new MessageEvent("block", {
      data: JSON.stringify({ data: { transactions: 1, ...data } }),
    }));
    emit({ height: "1", validator_update: true });
    emit({ height: "2", block_hash: "private-body", block_time: "2026-01-01T00:00:00Z" });
    emit({ height: "3", block_hash: "F".repeat(64), block_time: "2026-02-30T00:00:00Z" });
    emit({ height: "4", validator_update: "true", block_hash: "AC".repeat(32), block_time: "2026-01-01T00:00:00Z" });
    emit({ height: "9007199254740993", validator_update: true, block_hash: "AB".repeat(32), previous_hash: "CD".repeat(32),
      block_time: "2026-01-01T00:00:00.123456789Z", txs: ["private-body"] });
  });
  await expect(feed.locator("li")).toHaveCount(5);
  const filter = feed.getByRole("combobox");
  await filter.selectOption("Governance");
  await expect(feed.locator("li")).toHaveCount(1);
  await expect(feed.locator("li")).toContainText("Validator change scheduled for #9007199254740995");
  await expect(feed.locator("details")).toHaveCount(1);
  await expect(feed).not.toContainText(/private-body|FFFF/);
  const summary = feed.locator("summary");
  await expect(summary).toHaveText("Block details · #9007199254740993");
  await summary.press("Enter");
  await expect(feed.locator("code")).toHaveText(["2026-01-01T00:00:00.123456789Z", "AB".repeat(32), "CD".repeat(32)]);
  expect(await feed.locator("ol").evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
  await expect(feed.locator("dd").first()).toContainText("Voting power changes at block #9007199254740995");
  await filter.selectOption("Chain");
  await expect(feed.locator("li")).toHaveCount(5);
  await expect(feed.locator("details[open]")).toHaveCount(1);
  await send("access");
  await expect(feed.locator("details")).toHaveCount(0);
  await expect(feed).not.toContainText("AB".repeat(32));
});

test("live messages search by arrival time without guessing an ID or losing older completions", async ({ page }) => {
  await page.setViewportSize({ width: 350, height: 780 });
  const send = await liveShell(page, r => r.fulfill({ json: graph }));
  await page.evaluate(() => window.feed.onopen());
  const feed = page.locator(".mx-live-feed");
  await feed.locator(".mx-live-toggle").click();
  const now = "2026-01-01T00:00:00Z", old = "2020-01-01T00:00:00Z";
  await page.clock.setFixedTime(new Date(now));
  const item = (pipe_id, created_at, completed_at) => ({
    pipe_id, from_agent: "A", to_agent: "B", payload: "report " + pipe_id,
    status: "completed", created_at, completed_at,
  });
  const cursors = [];
  await page.route("**/dashboard/pipeline?**", r => {
    const cursor = new URL(r.request().url()).searchParams.get("cursor") || "";
    cursors.push(cursor);
    const [items, next_cursor] = {
      "": [[item("recent", now), item("other", "2025-12-31T23:59:40Z"), item("prior", old, old)], "second"],
      second: [[item("missing", old, "invalid"), item("later", old, "2026-01-01T00:00:11Z")], "third"],
      third: [[item("resolved", old, "2026-01-01T00:00:10Z")], ""],
    }[cursor];
    return r.fulfill({ json: { items, next_cursor, has_more: !!next_cursor } });
  });
  await send("pipeline_send", "pipeline_complete");
  const search = feed.getByRole("button", { name: /Search near this time/ });
  await expect(search).toHaveCount(2);
  expect(cursors).toEqual([]);
  const history = page.getByRole("dialog", { name: "Agent messages" });
  const rows = history.locator("details");
  await search.last().press("Enter");
  await expect(history.getByText(/carries no message ID/)).toBeVisible();
  const windowSize = history.getByRole("combobox", { name: "Time before and after" });
  await expect(rows).toHaveCount(2);
  await expect(rows.last().locator("summary")).toContainText("Sent 20 seconds before notification");
  await windowSize.selectOption("10");
  await expect(rows).toHaveCount(1);
  await expect(rows.locator("summary")).toContainText("Message ID · recent");
  await expect(rows).toContainText("report recent");
  await history.getByRole("checkbox", { name: /Sent within/ }).uncheck();
  await expect(rows).toHaveCount(3);
  await expect(windowSize).toHaveCount(0);
  await page.keyboard.press("Escape");
  await expect(search.last()).toBeFocused();
  await search.first().press("Enter");
  await expect(history.getByRole("checkbox", { name: /Completed within/ })).toBeChecked();
  await windowSize.selectOption("10");
  await expect(rows).toHaveCount(0);
  await history.getByRole("searchbox").fill("report");
  await history.getByRole("button", { name: "Search older messages" }).click();
  await expect(rows).toHaveCount(1);
  await expect(rows).toContainText("report resolved");
  await expect(rows.locator("summary")).toContainText("Completed ·");
  await expect(rows.locator("summary")).toContainText("Completed 10 seconds after notification");
  expect(await history.evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
  expect(cursors.slice(-2)).toEqual(["second", "third"]);
  await send("access");
  await expect(history).toHaveCount(0);
  await expect(search).toHaveCount(0);
});

test("live submission beyond the loaded graph requires an explicit exact source read", async ({ page }) => {
  const send = await liveShell(page, r => r.fulfill({ json: graph }));
  await page.evaluate(() => window.feed.onopen());
  const feed = page.locator(".mx-live-feed");
  await feed.locator(".mx-live-toggle").click();
  const reads = [];
  await page.route("**/dashboard/memory/*/lineage", route => {
    reads.push(new URL(route.request().url()).pathname);
    if (reads.length === 1) return route.fulfill({ status:404 });
    const mismatch = reads.length === 2;
    return route.fulfill({ json: {
      chain_id:"local", sources:[], derivatives:[], signers:[],
      record:{ id:mismatch ? "1" : "beyond", author:"Mira", domain:"Design", status:"committed",
        content:mismatch ? "Unrelated filing" : "Confirmed off-map record", content_hash:"c".repeat(64) },
    } });
  });
  await page.evaluate(() => {
    for (const memory_id of ["beyond", "../other", "", "a".repeat(129)]) {
      window.feed.dispatchEvent(new MessageEvent("remember", {
        data:JSON.stringify({ memory_id, content:"Unverified body" }),
      }));
    }
  });
  await expect(feed.locator("ol li")).toHaveCount(4);
  const check = feed.getByRole("button",{name:/Check for source trail/});
  await expect(check).toHaveCount(1);
  expect(reads).toEqual([]);
  await check.press("Enter");
  const trail = page.getByRole("dialog",{name:"Source trail"});
  await expect(trail.getByRole("alert")).toContainText("pending or unavailable");
  const refresh = trail.getByRole("button",{name:"Refresh",exact:true});
  await refresh.press("Enter");
  await expect.poll(() => reads.length).toBe(2);
  await expect(trail.getByRole("alert")).toBeVisible();
  await expect(trail).not.toContainText("Unrelated filing");
  await refresh.press("Enter");
  await expect(trail).toContainText("Confirmed off-map record");
  await expect(page.locator("body")).not.toContainText("Unverified body");
  await expect(feed).not.toContainText("Memory committed");
  await page.keyboard.press("Escape");
  await expect(check).toBeFocused();
  await check.press("Enter");
  await expect(trail).toContainText("Confirmed off-map record");
  await send("access");
  await expect(trail).toHaveCount(0);
  await expect(check).toHaveCount(0);
  expect(reads).toEqual(Array(4).fill("/v1/dashboard/memory/beyond/lineage"));
});

test("live activity checks a committed source outside the filtered map and retires it on access change", async ({ page }) => {
  await page.setViewportSize({ width: 350, height: 770 });
  const send = await liveShell(page, r => r.fulfill({ json: graph }));
  await page.evaluate(() => window.feed.onopen());
  const search = page.getByRole("searchbox", { name: "Search loaded memories" });
  await search.fill("First observation");
  const feed = page.locator(".mx-live-feed");
  await feed.locator(".mx-live-toggle").click();
  let allowed = true;
  const reads = [];
  await page.route("**/dashboard/memory/*/lineage", route => {
    reads.push(new URL(route.request().url()).pathname);
    return allowed ? route.fulfill({ json: {
      chain_id: "local", sources: [], derivatives: [], signers: [],
      record: { id: "1", author: "Mira", domain: "Design", status: "committed",
        content: "Verified review from ledger", content_hash: "c".repeat(64) },
    } }) : route.fulfill({ status: 403 });
  });
  await page.evaluate(() => {
    for (const memory_id of ["1", "hidden"]) window.feed.dispatchEvent(new MessageEvent("remember", {
      data: JSON.stringify({ memory_id, content: "Never show the event body" }),
    }));
  });
  const action = feed.getByRole("button", { name: /View source trail/ });
  await expect(action).toHaveCount(1);
  await expect(action).toHaveAccessibleName(/Mira/);
  expect(reads).toEqual([]);
  const trail = page.getByRole("dialog", { name: "Source trail" });
  for (const [index, grant] of [true, false, true, true].entries()) {
    allowed = grant;
    await action.press("Enter");
    if (grant) await expect(trail).toContainText("Verified review from ledger");
    else {
      await expect(trail.getByRole("alert")).toBeVisible();
      await expect(trail).not.toContainText("Verified review from ledger");
    }
    await expect(trail).not.toContainText("Never show the event body");
    if (index === 3) break;
    if (index === 2) {
      await send(...Array(101).fill("pipeline_complete"));
      await expect(feed.locator('li[data-kind="Memory"] button')).toHaveCount(0);
      await page.keyboard.press("Escape");
      await expect(feed.locator(".mx-live-toggle")).toBeFocused();
      await page.evaluate(() => window.feed.dispatchEvent(new MessageEvent("remember", {
        data: JSON.stringify({ memory_id: "1" }),
      })));
      continue;
    }
    await page.keyboard.press("Escape");
    await expect(action).toBeFocused();
    await expect(search).toHaveValue("First observation");
    await expect(page.locator("aside blockquote")).toHaveText("First observation");
  }
  await send("access");
  await expect(trail).toHaveCount(0);
  await expect(action).toHaveCount(0);
  expect(reads).toEqual(Array(4).fill("/v1/dashboard/memory/1/lineage"));
});

test("live graph reconnect starts a fresh retry window after stale projections", async ({ page }) => {
  await page.clock.install();
  let reads = 0;
  await liveShell(page, route => route.fulfill({ json: ++reads <= 5
    ? { ...graph, stale_cache: true }
    : { ...graph, nodes: [...graph.nodes, { ...graph.nodes[0], id: "newly-committed" }] },
  }));
  await page.clock.pauseAt(new Date(Date.now() + 500));
  for (const [n, delay] of [1000, 2000, 4000].entries()) {
    await page.clock.fastForward(delay);
    await expect.poll(() => reads).toBe(n + 2);
    await expect(page.locator(".memory-explorer")).not.toContainText("Updating…");
  }
  await page.evaluate(() => window.feed.onopen());
  await page.clock.fastForward(1500);
  await expect.poll(() => reads).toBe(5);
  await expect(page.locator(".memory-explorer")).not.toContainText("Updating…");
  await page.clock.fastForward(1000);
  await expect(page.locator(".mx-list button")).toHaveCount(5);
  expect(reads).toBe(6);
});

test("live graph coalesces events, respects rewound threads and catches up after reconnect", async ({
  page,
}) => {
  let loads = 0;
  const next = structuredClone(graph);
  next.nodes[0].content = "Revised observation";
  next.nodes.push({
    ...graph.nodes[0],
    id: "added",
    content: "Additional review",
    created_at: "2026-01-09T00:00:00Z",
  });
  next.edges.push({ source: "added", target: "1", type: "supports" });
  const send = await liveShell(page, (r) =>
    r.fulfill({ json: ++loads === 1 ? graph : next }),
  );
  await page.getByText("2D links", { exact: true }).click();
  await page.getByText("Follow thread").click();
  await openTimeline(page);
  await page.getByRole("slider").fill("0");
  await send("remember", "task", "consensus", "import");
  await expect(page.locator(".mx-hub")).toContainText("Revised observation");
  expect(loads).toBe(2);
  await expect(page.locator(".mx-list button")).toHaveCount(1);
  await expect(page.locator(".memory-explorer")).not.toContainText(
    "Event payload",
  );
  await page.getByText("Latest", { exact: true }).click();
  await expect(page.locator(".mx-strip")).toContainText("Additional review");
  await page.getByText("Exit thread").click();
  await expect(page.locator(".mx-hub")).toContainText("Decision");
  next.nodes[3].content = "Reviewed decision";
  await page.evaluate(() => window.feed.onopen());
  await expect(page.locator(".mx-hub")).toContainText("Reviewed decision");
  await expect(page.locator('[data-tour="scope"]')).toContainText(
    "Live updates on",
  );
});

test("arrival cues compare only refreshed IDs and keep the inspected memory in place", async ({
  page,
}) => {
  let data = structuredClone(graph);
  const send = await liveShell(page, (r) => r.fulfill({ json: data }));
  const cue = page.locator(".mx-arrivals"),
    labels = page.locator(".mx-arrival-label");
  const current = page.locator(".memory-explorer aside blockquote");
  await expect(cue).toHaveCount(0);
  data.nodes[1].content = "Edited";
  data.nodes.push(
    {
      ...data.nodes[0],
      id: "late",
      content: "Earlier report",
      created_at: "2023-01-01T00:00:00Z",
    },
    {
      ...data.nodes[3],
      id: "now",
      content: "Incoming review",
      created_at: "2026-02-01T00:00:00Z",
    },
  );
  await send("remember", "update");
  await expect(cue).toContainText("2 new to this view");
  await expect(labels).toHaveCount(2);
  await expect(current).toContainText("Decision");
  await expect(page.locator(".memory-explorer")).not.toContainText(
    "Event payload",
  );
  const review = cue.getByText("Review next");
  await review.press("Enter");
  await expect(current).toHaveText("Incoming review");
  await review.press("Space");
  await expect(current).toHaveText("Earlier report");
  await cue.getByText("Dismiss highlights").click();
  await expect(cue).toHaveCount(0);
  await expect(
    page.getByRole("region", { name: "Memory map and timeline" }),
  ).toBeFocused();
  await page.getByLabel("Search loaded memories").fill("Incoming");
  await page.getByLabel("Search loaded memories").fill("");
  await expect(labels).toHaveCount(0);
  await expect(current).toHaveText("Earlier report");
  data.nodes.push({ ...data.nodes[0], id: "follow", content: "Follow up" });
  await page.locator('[data-tour="refresh"]').click();
  await expect(cue).toContainText("1 new to this view");
  data = { ...graph, nodes: graph.nodes.slice(0, 1), edges: [] };
  await send("access");
  await expect(page.locator(".mx-list button")).toHaveCount(1);
  await expect(cue).toHaveCount(0);
  await expect(page.locator(".memory-explorer")).not.toContainText(
    "Earlier report",
  );
  data = graph;
  await send("access");
  await expect(page.locator(".mx-list button")).toHaveCount(4);
  await expect(cue).toHaveCount(0);
});
test("arrival cues exclude cached gaps, partial reads and time travel", async ({
  page,
}) => {
  await open(page);
  const cue = page.locator(".mx-arrivals");
  const refresh = async (data) => {
    await page.route("**/memory/graph?*", (r) => r.fulfill({ json: data }), {
      times: 1,
    });
    await page.getByText("Refresh", { exact: true }).click();
    await expect(page.locator('[data-tour="refresh"]')).toBeEnabled();
  };
  const subset = { ...graph, nodes: graph.nodes.slice(0, 2), edges: [] };
  await refresh({ ...subset, stale_cache: true });
  await expect(page.getByRole("status")).toContainText("Cached map");
  await refresh(graph);
  await expect(page.locator(".mx-list button")).toHaveCount(4);
  await expect(cue).toHaveCount(0);
  await refresh({ ...subset, projection: { partial: true } });
  await refresh(graph);
  await expect(cue).toHaveCount(0);
  await openTimeline(page);
  await page.getByLabel("Creation time").fill("0");
  await refresh({
    ...graph,
    nodes: [
      ...graph.nodes,
      { ...graph.nodes[1], id: "other", content: "Later arrival" },
    ],
  });
  await page.getByText("Latest", { exact: true }).click();
  await expect(page.locator(".mx-list")).toContainText("Later arrival");
  await expect(cue).toHaveCount(0);
});
test("arrival ripple settles and large or reduced-motion refreshes stay static", async ({
  page,
}) => {
  await open(page, denseScene(250));
  await page.locator(".mx-options-toggle").click();
  await page.getByLabel("Link flow").selectOption("off");
  await page.locator(".mx-options-toggle").click();
  const frames = () => page.evaluate(() => window.framesDrawn);
  async function add(size, amount) {
    await page.route(
      "**/memory/graph?*",
      (r) => r.fulfill({ json: denseScene(size) }),
      { times: 1 },
    );
    await page.getByText("Refresh", { exact: true }).click();
    await expect(page.locator(".mx-arrivals")).toContainText(
      amount + " new to this view",
    );
    await expect(page.locator("aside blockquote")).toHaveText("Finding 249");
  }
  const before = await frames();
  await add(251, 1);
  await page.waitForFunction((n) => window.framesDrawn > n + 4, before);
  await page.waitForTimeout(840);
  async function idle() {
    await page.waitForTimeout(100);
    const count = await frames();
    await page.waitForTimeout(200);
    expect(await frames()).toBe(count);
  }
  await idle();
  await add(499, 248);
  await idle();
  await page.emulateMedia({ reducedMotion: "reduce" });
  await add(500, 1);
  await idle();
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByText("Review memory", { exact: true }).press("Enter");
  await expect(
    page.getByRole("complementary", { name: "Memory details" }),
  ).toBeFocused();
  await expect(page.locator("aside blockquote")).toHaveText("Finding 499");
});

test("access changes hide open evidence, fence an older graph load and recover only from a fresh read", async ({
  page,
}) => {
  let loads = 0,
    old,
    check;
  const send = await liveShell(page, (r) => {
    loads++;
    if (loads === 2) {
      old = r;
      return;
    }
    if (loads === 3) {
      check = r;
      return;
    }
    return r.fulfill({
      json: loads === 1 ? graph : { nodes: [graph.nodes[1]], edges: [] },
    });
  });
  await page.getByText("View source trail", { exact: true }).click();
  await expect(page.locator(".mx-trail")).toBeVisible();
  await send("remember");
  await expect.poll(() => !!old).toBe(true);
  await send("access");
  await expect.poll(() => !!check).toBe(true);
  await expect(
    page.locator(".memory-explorer .mx-list,.mx-trail,.memory-explorer canvas"),
  ).toHaveCount(0);
  await check.fulfill({ status: 403 });
  await expect(page.locator(".memory-explorer [role=alert]")).toBeVisible();
  await old.fulfill({ json: graph });
  await page.getByText("Try again", { exact: true }).click();
  await expect(page.locator(".mx-list button")).toHaveCount(1);
  await expect(page.locator(".memory-explorer")).not.toContainText("Decision");
  await expect(page.locator("aside blockquote")).toHaveText(
    "Independent review",
  );
});

test("a live projection cannot silently widen an empty hour or a missing thread", async ({
  page,
}) => {
  const next = structuredClone(graph);
  const send = await liveShell(page, (r) => r.fulfill({ json: next }));
  await openTimeline(page);
  await page.locator(".mx-hours summary").click();
  await page.locator(".mx-bins button:enabled").click();
  next.nodes.pop();
  await send("update");
  await expect(page.getByText("Show all hours")).toBeVisible();
  await expect(page.locator(".mx-list button")).toHaveCount(0);
  await page.getByText("Show all hours").click();
  await page.locator(".mx-list").getByText("Independent review").click();
  await page.getByText("Follow thread").click();
  next.nodes.splice(1, 1);
  await send("remember");
  await expect(page.getByText(/starting memory is no longer/)).toBeVisible();
  await expect(page.locator(".mx-list button")).toHaveCount(0);
  await page.getByText("Exit thread").click();
  await expect(page.locator(".mx-list button")).toHaveCount(2);
});

test("brain controls preserve link evidence while isolating typed relationships on both maps", async ({
  page,
}) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await open(page);
  await page.locator(".mx-list").getByText("Independent review").click();
  const key = page.locator(".mx-map-key");
  await expect(key).toContainText("Child record");
  await expect(key).toContainText("Supported by");
  await page.locator(".mx-options-toggle").click();
  await expect(page.locator(".mx-options")).toContainText("Reduce Motion");
  await page.getByLabel("Map links").selectOption("typed");
  await expect(key).not.toContainText("Child record");
  await expect(key).toContainText("Supported by");
  await expect(page.locator("aside .mx-item")).toHaveCount(2);
  await page.getByText("2D links", { exact: true }).click();
  await expect(page.locator(".mx-diagram button")).toHaveCount(1);
  await expect(page.locator(".mx-diagram")).toContainText("Supported by");
  await page.locator(".mx-options-toggle").click();
  await page.getByText("Typed only ×").click();
  await expect(page.locator(".mx-diagram button")).toHaveCount(2);
  await page.getByText("3D brain", { exact: true }).click();
  await page.setViewportSize({ width: 350, height: 740 });
  await page.locator(".mx-options-toggle").click();
  await page.getByLabel("Brain surface opacity").fill("0");
  await expect(page.getByLabel("Brain surface opacity")).toHaveAttribute(
    "aria-valuetext",
    "0%",
  );
  expect(
    await page
      .locator(".mx-options")
      .evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBe(true);
});
test("continuous rotation and link flow stop on manual control or reduced motion", async ({
  page,
}) => {
  await open(page);
  const frames = () => page.evaluate(() => window.framesDrawn);
  async function idle() {
    await page.waitForTimeout(250);
    const n = await frames();
    await page.waitForTimeout(220);
    expect(await frames()).toBe(n);
  }
  async function moving() {
    await page.waitForFunction(
      (n) => window.framesDrawn > n + 4,
      await frames(),
    );
  }
  await page.locator(".mx-options-toggle").click();
  await page.getByLabel("Link flow").selectOption("off");
  await idle();
  await page.getByText("Auto-rotate").click();
  await moving();
  await page.locator("canvas").press("ArrowLeft");
  await expect(page.getByText("Auto-rotate")).toBeVisible();
  // The key that stops the scan must also perform its own eased rotation.
  await moving();
  await page.waitForTimeout(800);
  await idle();
  await page.getByLabel("Link flow").selectOption("repeat");
  await moving();
  await page.getByText("Auto-rotate").click();
  await page.emulateMedia({ reducedMotion: "reduce" });
  await expect(page.locator(".mx-options")).toContainText("Reduce Motion");
  await idle();
  await page.emulateMedia({ reducedMotion: "no-preference" });
  await expect(page.getByLabel("Link flow")).toHaveValue("off");
  await idle();
});

const channels = {
  neurons: ["Lin", "Mira", "Atlas"].map((agent_id) => ({
    agent_id,
    name: "Reviewer",
    role: "member",
  })),
  synapses: [
    { from_agent: "Lin", to_agent: "Mira", count: 3 },
    { from_agent: "Mira", to_agent: "Lin", count: 1 },
    { from_agent: "Lin", to_agent: "hidden", count: 40 },
  ],
};
test("connections separate peer direction, authorship and exact local message references", async ({
  page,
}) => {
  await open(page, evidenceGraph);
  await page.route("**/network/synapses", (r) => r.fulfill({ json: channels }));
  await page.route("**/memory/engrams?**", (r) =>
    r.fulfill({
      json: {
        agent_id: "Lin",
        engrams: [
          { ...evidenceGraph.nodes[3], corroborators: ["Atlas", "hidden"] },
        ],
        continuation_required: true,
      },
    }),
  );
  const message = {
    pipe_id: pipeId,
    from_agent: "Mira",
    to_agent: "Lin",
    payload: "Review " + taskId,
    result: "Confirmed",
  };
  const participant = {
    agent_id: "Lin",
    direction: "conversation",
    peer_id: "Mira",
  };
  let fault = "wrong sender";
  await page.route("**/dashboard/pipeline?**", (r) => {
    const params = Object.fromEntries(new URL(r.request().url()).searchParams);
    expect(params).toMatchObject(participant);
    const bad = { ...message, pipe_id: "other", payload: "unrelated content" };
    if (fault === "wrong sender") bad.from_agent = "Mira2";
    if (fault === "remote") bad.destination_chain_id = "other";
    return r.fulfill({
      json: {
        participant:
          fault === "wrong peer"
            ? { ...participant, peer_id: "Atlas" }
            : participant,
        items: fault ? [message, bad] : [message],
        has_more: false,
      },
    });
  });
  await page.getByText("Agent connections", { exact: true }).click();
  const panel = page.locator(".mx-channels");
  await expect(panel).toContainText("3 sent · 1 received · 1 peer");
  await expect(panel).toContainText("Partial results");
  await expect(panel).not.toContainText("hidden");
  await expect(panel.getByText("Show on map")).toBeVisible();
  const conversation = panel.getByText("Search conversation");
  await conversation.press("Enter");
  const dialog = page.locator(".mx-evidence:not(.mx-channels)");
  for (const next of ["remote", "wrong peer", ""]) {
    await expect(dialog.getByRole("alert")).toBeVisible();
    await expect(dialog.locator("details")).toHaveCount(0);
    fault = next;
    await dialog.getByRole("button", { name: "Try again" }).click();
  }
  await expect(dialog.locator("details")).toHaveCount(1);
  await dialog.getByRole("searchbox").fill("Confirmed");
  await dialog.locator("summary").click();
  await dialog.getByText(/mentions memory ID/).click();
  await expect(page.locator("dialog")).toHaveCount(0);
  await expect(page.locator("blockquote")).toContainText("Decision");
});

test("a delayed clipboard result cannot confirm the next agent's ID", async ({ page }) => {
  await open(page);
  await page.route("**/network/synapses", r => r.fulfill({ json: channels }));
  await page.evaluate(() => {
    Object.defineProperty(navigator, "clipboard", {
      value: {
        writeText: id => new Promise(resolve => {
          window.copyRequest = { id, resolve };
        }),
      },
    });
  });
  await page.getByText("Agent connections", { exact: true }).click();
  const panel = page.locator(".mx-channels");
  await panel.getByText("Copy ID").click();
  await panel.locator(".mx-peer").click();
  await expect(panel.locator(".mx-agent-id small")).toHaveText("Mira");
  const copied = await page.evaluate(async () => {
    window.copyRequest.resolve();
    await new Promise(requestAnimationFrame);
    return window.copyRequest.id;
  });
  expect(copied).toBe("Lin");
  await expect(panel.locator(".mx-agent-id button")).toHaveText("Copy ID");
});

test("stalled connection and author lookups offer retries", async ({ page }) => {
  await open(page);
  await page.clock.install();
  let network, author;
  await page.route("**/network/synapses", r => {
    if (network) return r.fulfill({ json: channels });
    network = r;
  });
  await page.route("**/memory/engrams?**", r => {
    if (author) return r.fulfill({ json: { agent_id: "Lin", engrams: [] } });
    author = r;
  });
  await page.getByText("Agent connections", { exact: true }).click();
  const panel = page.locator(".mx-channels");
  await expect.poll(() => !!network).toBe(true);
  await page.clock.fastForward(15500);
  await panel.getByRole("button", { name: "Try again" }).click();
  await expect.poll(() => !!author).toBe(true);
  await page.clock.fastForward(15500);
  await panel.getByRole("button", { name: "Retry memories" }).click();
  await expect(panel).toContainText("No authored memories returned.");
  await network.abort();
  await author.abort();
});

test("agent switches discard delayed authors, and revoked connections clear the panel", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 800 });
  await open(page);
  let denied = false,
    old;
  await page.route("**/network/synapses", (r) =>
    denied ? r.fulfill({ status: 403 }) : r.fulfill({ json: channels }),
  );
  await page.route("**/memory/engrams?**", (r) => {
    if (r.request().url().endsWith("=Lin")) {
      old = r;
      return;
    }
    return r.fulfill({ json: { agent_id: "Mira", engrams: [graph.nodes[1]] } });
  });
  await page.getByText("Agent connections", { exact: true }).click();
  const panel = page.locator(".mx-channels");
  await expect.poll(() => !!old).toBe(true);
  await panel.locator(".mx-peer").click();
  await expect(panel).toContainText("Independent review");
  await old.fulfill({ json: { agent_id: "Lin", engrams: [graph.nodes[3]] } });
  await expect(panel).not.toContainText("Decision");
  await expect(panel).toContainText("1 sent · 3 received");
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  denied = true;
  await panel.getByText("Refresh connections").click();
  await expect(panel.getByRole("alert")).toBeVisible();
  await expect(panel).not.toContainText("Independent review");
  await expect(panel.locator("select")).toHaveCount(0);
});

test("agent network separates traffic from corroboration and removes withdrawn peers on a live tick", async ({
  page,
}) => {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  let current = structuredClone(channels);
  await page.route("**/network/synapses", (r) => r.fulfill({ json: current }));
  await page.route("**/memory/engrams?**", (r) =>
    r.fulfill({
      json: {
        agent_id: "Lin",
        engrams: [{ ...graph.nodes[3], corroborators: ["Atlas", "hidden"] }],
      },
    }),
  );
  await page.getByText("Agent connections", { exact: true }).click();
  const net = page.locator(".mx-network");
  const pin = (id) =>
    net.getByRole("button", { name: "Inspect agent " + id, exact: true });
  await expect(pin("Mira")).toBeVisible();
  await expect(pin("Atlas")).toHaveCount(0);
  const canvas = net.locator("canvas");
  await canvas.press("ArrowRight");
  await page.getByText("Map corroborators").click();
  await expect(pin("Atlas")).toBeVisible();
  await expect(pin("Mira")).toHaveCount(0);
  await expect(net).toContainText("Memory corroboration");
  await expect(net).not.toContainText("hidden");
  await net.getByText("Back to traffic").click();
  await expect(pin("Mira")).toBeVisible();
  current.synapses[0].count = 9;
  await send("connectome");
  await expect(page.locator(".mx-channel-grid")).toContainText(
    "9 sent · 1 received",
  );
  current.neurons = current.neurons.filter((n) => n.agent_id !== "Mira");
  await send("connectome");
  await expect(pin("Mira")).toHaveCount(0);
  await expect(page.locator(".mx-channel-grid")).toContainText(
    "No visible peer traffic",
  );
  await page.route("**/memory/graph?limit=250&status=committed", (r) =>
    r.fulfill({ status: 403 }),
  );
  await send("access");
  await expect(page.locator(".mx-channels")).toHaveCount(0);
  await expect(page.locator(".memory-explorer [role=alert]")).toBeVisible();
});
test("a withdrawn agent stays deselected when it rejoins the roster", async ({ page }) => {
  const send = await liveShell(page, r => r.fulfill({ json: graph }));
  let current = channels;
  await page.route("**/network/synapses", r => r.fulfill({ json: current }));
  await page.route("**/memory/engrams?**", r => r.fulfill({
    json: { agent_id: new URL(r.request().url()).searchParams.get("agent"), engrams: [] },
  }));
  await page.getByText("Agent connections", { exact: true }).click();
  const picker = page.getByLabel("Inspect agent", { exact: true });
  await picker.selectOption("Mira");
  await expect(picker).toHaveValue("Mira");
  const canvas = await page.locator(".mx-channels canvas").elementHandle();
  current = { ...channels, neurons: channels.neurons.filter(n => n.agent_id !== "Mira") };
  await send("connectome");
  const option = picker.locator('option[value="Mira"]');
  await expect(option).toHaveCount(0);
  current = channels;
  await send("connectome");
  await expect(option).toHaveCount(1);
  await expect(picker).toHaveValue("");
  await expect(page.locator(".mx-channels")).toContainText("no longer in the visible roster");
  await picker.selectOption("Mira");
  await expect(page.locator(".mx-channels")).not.toContainText("no longer in the visible roster");
  expect(await canvas.evaluate(el => el.isConnected)).toBe(true);
});

test("reduced-motion network supports keyboard peer selection and list-only inspection", async ({
  page,
}) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.setViewportSize({ width: 375, height: 800 });
  await open(page);
  await page.route("**/network/synapses", (r) => r.fulfill({ json: channels }));
  await page.route("**/memory/engrams?**", (r) =>
    r.fulfill({
      json: {
        agent_id: new URL(r.request().url()).searchParams.get("agent"),
        engrams: [],
      },
    }),
  );
  await page.getByText("Agent connections", { exact: true }).click();
  const net = page.locator(".mx-network");
  await net.getByRole("button", { name: "Inspect agent Mira" }).press("Enter");
  await expect(page.getByLabel("Inspect agent", { exact: true })).toHaveValue(
    "Mira",
  );
  await expect(net.getByText("Auto-rotate")).toHaveCount(0);
  await net.getByText("Hide 3D").click();
  await expect(net.locator("canvas")).toHaveCount(0);
  await page.locator(".mx-peer").click();
  await expect(page.getByLabel("Inspect agent", { exact: true })).toHaveValue(
    "Lin",
  );
  await expect(page.locator(".mx-channel-grid")).toContainText(
    "3 sent · 1 received",
  );
});

test("roster includes quiet identities, keeps directed traffic and opens exact IDs without prefetching authors", async ({
  page,
}) => {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  const current = structuredClone(channels);
  const long = "agent-" + "k".repeat(90);
  current.neurons.push({
    agent_id: long,
    name: "Reviewer",
    role: "validator",
    domain: "Research",
  });
  current.neurons = current.neurons.filter((a) => a.agent_id !== "Lin");
  current.synapses.push({
    from_agent: "Mira",
    to_agent: "Atlas",
    count: 4,
    last_fired: "2026-12-09T08:00:00Z",
  });
  const reads = [];
  await page.route("**/network/synapses", (r) => r.fulfill({ json: current }));
  await page.route("**/memory/engrams?**", (r) => {
    const agent_id = new URL(r.request().url()).searchParams.get("agent");
    reads.push(agent_id);
    return r.fulfill({ json: { agent_id, engrams: [] } });
  });
  await page.getByText("Agent connections", { exact: true }).click();
  const panel = page.locator(".mx-channels");
  const rows = panel.locator(".mx-directory-row");
  await expect(rows).toHaveCount(3);
  await expect(panel).not.toContainText("hidden");
  await expect(rows.filter({ hasText: "Mira" })).toContainText(
    "4 sent · 0 received",
  );
  await expect(rows.filter({ hasText: "Atlas" })).toContainText(
    "0 sent · 4 received",
  );
  await expect(rows.filter({ hasText: long })).toContainText(
    "No retained traffic shown",
  );
  const canvas = await panel.locator("canvas").elementHandle();
  await panel.getByLabel("Sort agent list").selectOption("name");
  await panel.getByLabel("Filter agent list").fill("reviewer research");
  await expect(rows).toHaveCount(1);
  expect(reads).toEqual([]);
  await page.setViewportSize({ width: 350, height: 760 });
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await rows.press("Enter");
  await expect(panel.locator(".mx-agent-id")).toContainText(long);
  await expect(panel).toContainText("No authored memories");
  expect(reads).toEqual([long]);
  await panel.getByText("All agents", { exact: true }).click();
  await expect(rows).toHaveCount(3);
  expect(await canvas.evaluate((el) => el.isConnected)).toBe(true);
  current.neurons = current.neurons.filter((n) => n.agent_id !== "Mira");
  await send("agent");
  await expect(rows).toHaveCount(2);
  await expect(panel).not.toContainText("Mira");
  await expect(rows.filter({ hasText: "Atlas" })).toContainText(
    "0 sent · 0 received",
  );
});

async function openTagFixture(page) {
  await open(page);

  const tagRecord = {
    id: "3",
    domain: "Design",
    author: "Lin",
    status: "committed",
    content: "Keep messages accessible from the task board.",
    content_hash: "a".repeat(64),
  };
  await page.route("**/dashboard/memory/3/lineage", (route) =>
    route.fulfill({
      json: {
        chain_id: "local",
        record: tagRecord,
        sources: [],
        derivatives: [],
        signers: [],
      },
    }),
  );
  return tagRecord;
}

for (const stalled of ["save", "confirmation"]) {
  test("stalled tag " + stalled + " allows a safe reload without a second write", async ({ page }) => {
    await openTagFixture(page);
    await page.clock.install();
    let writes = 0, blocked;
    await page.route("**/dashboard/memory/3/tags", (route) => {
      const save = route.request().method() === "PUT";
      if (save) writes++;
      if (writes && !blocked && save === (stalled === "save")) {
        blocked = route;
        return;
      }
      return route.fulfill({ json: {
        memory_id: "3", status: "updated", tags: writes ? [] : ["review"],
      } });
    });
    await page.getByRole("button", { name: "Edit tags" }).click();
    const dialog = page.getByRole("dialog");
    await dialog.getByRole("button", { name: "Remove tag review" }).click();
    await dialog.getByRole("button", { name: "Save tags" }).click();
    await expect.poll(() => !!blocked).toBe(true);
    await page.keyboard.press("Escape");
    await expect(dialog).toBeVisible();
    await page.clock.fastForward(20500);
    await expect(dialog.getByRole("alert")).toContainText("Could not confirm");
    await blocked.abort();
    await dialog.getByText("Reload tags").click();
    await expect(dialog.getByText("No tags")).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(dialog).toHaveCount(0);
    expect(writes).toBe(1);
  });
}

test("tag edits use verified content, preserve other tags and confirm saves by reading back", async ({
  page,
}) => {
  const tagRecord = await openTagFixture(page);
  let tags = ["review", "navigation"];

  let mode = "save";
  const writes = [];
  await page.route("**/dashboard/memory/3/tags", (route) => {
    if (route.request().method() === "PUT") {
      const body = route.request().postDataJSON();
      writes.push(body);
      if (mode === "conflict") return route.fulfill({ status: 409 });
      if (mode === "save") tags = body.tags;
      return route.fulfill({
        json: { memory_id: "3", status: "updated", tags: body.tags },
      });
    }
    return route.fulfill({ json: { memory_id: "3", tags } });
  });
  const edit = page.getByRole("button", { name: "Edit tags" });
  await edit.click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toContainText(tagRecord.content);
  await dialog.getByRole("button", { name: "Remove tag review" }).click();
  await page.keyboard.press("Escape");
  await expect(edit).toBeFocused();
  expect(writes).toEqual([]);
  await edit.click();
  const add = dialog.getByLabel("Memory tags");
  await add.fill("approved");
  await add.press("Enter");
  const save = dialog.getByRole("button", { name: "Save tags" });
  await save.click();
  await expect(dialog).toContainText("Tags saved.");
  expect(writes).toEqual([
    {
      expected_tags: ["review", "navigation"],
      tags: ["review", "navigation", "approved"],
      content_hash: tagRecord.content_hash,
    },
  ]);
  for (const failure of ["conflict", "unconfirmed"]) {
    mode = failure;
    await dialog.getByRole("button", { name: "Remove tag review" }).click();
    await save.click();
    await expect(dialog.getByRole("alert")).toContainText(
      mode === "conflict" ? "changed" : "Could not confirm",
    );
    await expect(save).toHaveCount(0);
    await dialog.getByText("Reload tags").click();
  }
  await expect(
    dialog.getByRole("button", { name: "Remove tag review" }),
  ).toBeVisible();
});
test("mismatched tag responses never become an empty editable list", async ({
  page,
}) => {
  await openTagFixture(page);
  const tags = ["review", "navigation"];

  await page.route("**/dashboard/memory/3/tags", (route) =>
    route.fulfill({ json: { memory_id: "other", tags } }),
  );
  await page.getByRole("button", { name: "Edit tags" }).click();
  await expect(page.getByRole("dialog").getByRole("alert")).toContainText(
    "Could not verify",
  );
  await expect(page.getByText("Save tags")).toHaveCount(0);
});

async function reviewForget(page) {
  const tagRecord = {
    id: "3",
    domain: "Design",
    author: "Lin",
    status: "committed",
    content: "Keep messages accessible from the task board.",
    content_hash: "a".repeat(64),
  };
  await page.route("**/dashboard/memory/3/lineage", (route) =>
    route.fulfill({
      json: {
        chain_id: "local",
        record: tagRecord,
        sources: [],
        derivatives: [],
        signers: [],
      },
    }),
  );

  await page.getByRole("button", { name: "Review forget request" }).click();
  await expect(page.getByRole("dialog")).toContainText(tagRecord.content);
  return page.getByRole("button", { name: "Submit forget request" });
}
test("forget receipt survives an early forget event without retaining withdrawn content", async ({
  page,
}) => {
  let visible = graph;
  const send = await liveShell(page, (r) => r.fulfill({ json: visible }));
  let pending;
  const requests = [];
  await page.route("**/dashboard/memory/3/forget", (r) => {
    requests.push(r.request().postDataJSON());
    pending = r;
  });
  const submit = await reviewForget(page);
  await page.getByRole("button", { name: "Cancel", exact: true }).click();
  await expect(page.getByRole("dialog")).toHaveCount(0);
  expect(requests).toEqual([]);
  await page.getByRole("button", { name: "Review forget request" }).click();
  await submit.click();
  await expect.poll(() => requests.length).toBe(1);
  visible = { nodes: [graph.nodes[1]], edges: [] };
  await send("forget");
  await expect(page.locator("blockquote")).toHaveText("Independent review");
  await expect(page.locator(".mx-receipt")).toContainText("Submitting");
  await pending.fulfill({
    status: 202,
    json: { status: "confirmation_pending" },
  });
  await expect(page.locator(".mx-receipt")).toContainText(
    "Confirmation pending",
  );
  await expect(page.locator(".mx-receipt")).not.toContainText("Memory 3");
  await expect(page.locator(".memory-explorer")).not.toContainText(
    "Keep messages accessible",
  );
  visible = graph;
  await send("access");
  await expect(page.locator("blockquote")).toContainText("Decision");
  await page.getByRole("button", { name: "Dismiss", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Review forget request" }),
  ).toHaveCount(0);
  expect(requests).toEqual([
    { chain_id: "local", content_hash: "a".repeat(64) },
  ]);
});
for (const [status, json, expected] of [
  [200, { status: "challenge_opened" }, "Challenge opened"],
  [
    200,
    { status: "consensus_submitted" },
    "Deprecation has not been confirmed",
  ],
  [200, { status: "deprecated" }, "Deprecation confirmed"],
  [
    409,
    { error: "memory deprecation was rejected: refused" },
    "ledger rejected",
  ],
  [403, {}, "Not authorized"],
  [412, {}, "could not be verified"],
  [
    503,
    { error: "Not sent: restarting" },
    "Signing is temporarily unavailable",
  ],
  [200, { status: "ok" }, "Outcome unknown"],
  [0, {}, "Outcome unknown"],
]) {
  test(`forget review handles ${status} ${json.status || expected}`, async ({
    page,
  }) => {
    await open(page);
    await page.route("**/dashboard/memory/3/forget", (r) =>
      status ? r.fulfill({ status, json }) : r.abort(),
    );
    const submit = await reviewForget(page);
    await submit.click();
    await expect(page.locator(".mx-receipt")).toContainText(expected);
  });
}

test("off-map governance survives navigation and clears the open editor on access loss", async ({
  page,
}) => {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  let denied = false,
    pending,
    tags = ["archive"],
    writes = [];
  await page.route("**/memory/list?**", (r) =>
    denied
      ? r.fulfill({ status: 403 })
      : r.fulfill({ json: { memories: [libraryTask] } }),
  );
  await page.route(`**/memory/${taskId}/lineage`, (r) =>
    r.fulfill({
      json: {
        chain_id: "local",
        record: {
          id: taskId,
          domain: "Design",
          author: "Atlas",
          content: libraryTask.content,
          status: "committed",
          content_hash: "b".repeat(64),
        },
        sources: [],
        derivatives: [],
        signers: [],
      },
    }),
  );
  await page.route(`**/memory/${taskId}/tags`, (r) => {
    if (r.request().method() === "PUT") {
      const body = r.request().postDataJSON();
      writes.push(body);
      tags = body.tags;
    }
    return r.fulfill({ json: { memory_id: taskId, tags, status: "updated" } });
  });
  await page.route(`**/memory/${taskId}/forget`, (r) => {
    pending = r;
    writes.push(r.request().postDataJSON());
  });
  const button = (name) => page.getByRole("button", { name, exact: true });
  await page.setViewportSize({ width: 390, height: 820 });
  await button("Search library").click();
  await button("Inspect details").click();
  await expect(button("Forget memory…")).toHaveCount(0);
  await expect(button("Change")).toHaveCount(0);
  await button("Edit tags").click();
  await page.getByLabel("Memory tags").fill("verified");
  await button("Add").click();
  await button("Save tags").click();
  await expect(page.getByRole("dialog")).toContainText("Tags saved.");
  await button("Close").click();
  await button("Inspect details").click();
  await button("Review forget request").click();
  await expect(page.getByRole("dialog")).toContainText(libraryTask.content);
  expect(
    await page
      .getByRole("dialog")
      .evaluate((d) => d.scrollWidth <= d.clientWidth),
  ).toBe(true);
  await button("Submit forget request").click();
  await expect(page.locator(".mx-receipt")).toContainText("Submitting");
  await button("Back to map").click();
  await expect(page.locator(".mx-list button")).toHaveCount(4);
  await expect(page.locator(".mx-receipt")).not.toContainText(taskId);
  await pending.fulfill({
    status: 202,
    json: { status: "confirmation_pending" },
  });
  await expect(page.locator(".mx-receipt")).toContainText(
    "Confirmation pending",
  );
  await button("Search library").click();
  await expect(page.locator(".mx-receipt")).toContainText(taskId);
  await button("Dismiss").click();
  await button("Inspect details").click();
  await expect(page.locator(".library-evidence")).toContainText(
    "Confirmation pending",
  );
  await expect(button("Review forget request")).toHaveCount(0);
  await page.getByLabel("Select all loaded results").check();
  await expect(button("Forget")).toBeDisabled();
  await button("Edit tags").click();
  await expect(button("Remove tag verified")).toBeVisible();
  denied = true;
  await send("access");
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await expect(page.locator(".search-page")).not.toContainText(
    libraryTask.content,
  );
  await expect(page.locator(".search-page").getByRole("alert")).toBeVisible();
  expect(writes).toEqual([
    {
      tags: ["archive", "verified"],
      expected_tags: ["archive"],
      content_hash: "b".repeat(64),
    },
    { chain_id: "local", content_hash: "b".repeat(64) },
  ]);
});

async function batchLibrary(page, { mismatch = false } = {}) {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  const memories = Array.from({ length: 5 }, (_, i) => ({
    ...libraryTask,
    memory_id: `selected-${i}`,
    content: `Evidence ${i}`,
    memory_type: i === 0 ? "fact" : "task",
  }));
  await page.route("**/memory/list?**", (r) =>
    r.fulfill({ json: { memories } }),
  );
  await page.route("**/memory/selected-*/lineage", (r) => {
    const i = Number(
      r
        .request()
        .url()
        .match(/selected-(\d+)/)[1],
    );
    return r.fulfill({
      json: {
        chain_id: "local",
        signers: [],
        sources: [],
        derivatives: [],
        record: {
          id: mismatch && i === 4 ? "wrong" : memories[i].memory_id,
          domain: "Design",
          author: "Atlas",
          content: memories[i].content,
          status: "committed",
          content_hash: String(i).repeat(64),
        },
      },
    });
  });
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Search library").click();
  await page.getByLabel("Select all loaded results").check();
  await button("Forget").click();
  return {
    send,
    button,
    submit: button("Submit 5 forget requests"),
    receipt: page.locator(".mx-receipt"),
  };
}
test("bulk review verifies every item and cancels before writes on a mismatched last record", async ({
  page,
}) => {
  const writes = [];
  page.on("request", (r) => {
    if (r.url().endsWith("/forget")) writes.push(r.url());
  });
  const { submit } = await batchLibrary(page, { mismatch: true });
  await expect(page.getByRole("dialog")).toContainText("Nothing was sent");
  await expect(submit).toHaveCount(0);
  expect(writes).toEqual([]);
});
test("bulk review sends in order, distinguishes verdicts and stops on pending confirmation", async ({
  page,
}) => {
  const { submit, receipt, button } = await batchLibrary(page);
  await page.setViewportSize({ width: 390, height: 820 });
  await expect(submit).toBeDisabled();
  await expect(page.getByRole("dialog")).toContainText("Evidence 4");
  expect(
    await page
      .getByRole("dialog")
      .evaluate((d) => d.scrollWidth <= d.clientWidth),
  ).toBe(true);
  const writes = [];
  let first;
  await page.route("**/memory/selected-*/forget", (r) => {
    const i = writes.length;
    writes.push([
      r.request().url().split("/").at(-2),
      r.request().postDataJSON().content_hash,
    ]);
    if (!i) {
      first = r;
      return;
    }
    if (i === 2)
      return r.fulfill({
        status: 409,
        json: { error: "memory deprecation was rejected: refused" },
      });
    return r.fulfill({
      status: i === 1 ? 200 : 202,
      json: { status: i === 1 ? "challenge_opened" : "confirmation_pending" },
    });
  });
  await page.getByLabel(/Include 1 durable fact/).check();
  await submit.click();
  await expect.poll(() => !!first).toBe(true);
  await expect(receipt).toContainText("Sending 1 of 5");
  expect(writes).toHaveLength(1);
  await first.fulfill({ json: { status: "deprecated" } });
  await expect(receipt).toContainText(
    "1 of 5 confirmed deprecated · 1 skipped",
  );
  for (const [i, verdict] of [
    "Deprecation confirmed",
    "Challenge opened",
    "ledger rejected",
    "Confirmation pending",
    "Skipped",
  ].entries())
    await expect(receipt.locator("li").nth(i)).toContainText(verdict);
  expect(writes).toEqual(
    [0, 1, 2, 3].map((i) => [`selected-${i}`, String(i).repeat(64)]),
  );
  await button("Back to map").click();
  await expect(receipt).not.toContainText("selected-");
  await expect(receipt).toContainText("1 skipped");
});
for (const stop of ["access change", "manual stop"]) {
  test(`${stop} during bulk forget cancels queued requests but keeps the in-flight result`, async ({
    page,
  }) => {
    const { send, submit, receipt } = await batchLibrary(page);
    const writes = [];
    await page.route("**/memory/selected-*/forget", (r) => {
      writes.push(r);
    });
    await page.getByLabel(/Include 1 durable fact/).check();
    await submit.click();
    await expect.poll(() => writes.length).toBe(1);
    if (stop === "manual stop")
      await receipt.getByText("Stop after current").click();
    else await send("access");
    await writes[0].fulfill({ json: { status: "consensus_submitted" } });
    await expect(receipt).toContainText("4 skipped");
    await expect(receipt).toContainText("Submitted to consensus");
    expect(writes).toHaveLength(1);
  });
}

test("selection toolbar separates ownership and marks only failed tag additions", async ({
  page,
}) => {
  await libraryShell(page);
  const memories = ["one", "two", "three"].map((memory_id) => ({
    ...libraryTask,
    memory_id,
  }));
  await page.route("**/memory/list?**", (r) =>
    r.fulfill({ json: { memories } }),
  );
  const writes = [];
  await page.route("**/memory/bulk", (r) => {
    writes.push(r.request().postDataJSON());
    return r.fulfill({
      json: {
        status: "partial",
        total: 3,
        updated: 2,
        changed: 1,
        unchanged: 1,
        failed_ids: ["two"],
      },
    });
  });
  await page.setViewportSize({ width: 390, height: 820 });
  await page.goto("http://explorer.test/ui/#/explore");
  await page.getByText("Search library", { exact: true }).click();
  await page.getByLabel("Select all loaded results").check();
  const bar = page.getByRole("region", { name: "Selected memories" });
  await expect(bar.getByText("Move", { exact: true })).toHaveCount(0);
  await bar.getByText("Domain ownership").click();
  await expect(bar).toContainText("including unselected records");
  expect(
    await bar.evaluate(
      (el) =>
        el.scrollWidth <= el.clientWidth &&
        el.getBoundingClientRect().right <= innerWidth,
    ),
  ).toBe(true);
  await bar.getByText("Review whole-domain transfer").click();
  await expect(page.getByText("Select the new owner")).toBeVisible();
  await page.getByRole("dialog").getByText("Cancel").click();
  expect(writes).toEqual([]);
  await bar.getByRole("textbox").fill("review");
  await bar.getByRole("textbox").press("Enter");
  await expect(page.locator(".mx-receipt")).toContainText(
    "1 added · 1 already tagged · 1 not updated",
  );
  await expect(page.getByText("Tag not updated", { exact: true })).toHaveCount(
    1,
  );
  await expect(page.locator(".memory-card").nth(1)).toContainText(
    "Tag not updated",
  );
  expect(writes).toEqual([
    { ids: ["one", "two", "three"], add_tags: ["review"] },
  ]);
});

for (const view of ["explore", "search"]) {
  test(`partial tag recovery in ${view} reviews only missed records still editable`, async ({
    page,
  }) => {
    await libraryShell(page);
    const writes = [];
    const memories = ["saved", "gone", "disputed", "missed"].map(
      (memory_id) => ({ ...libraryTask, memory_id, content: memory_id }),
    );
    await page.route("**/memory/list?**", (r) =>
      r.fulfill({
        json: {
          memories: writes.length
            ? [
                memories[3],
                { ...memories[2], status: "challenged" },
                memories[0],
              ]
            : memories,
        },
      }),
    );
    await page.route("**/memory/bulk", (r) => {
      writes.push(r.request().postDataJSON());
      return r.fulfill({
        json: {
          status: writes.length === 1 ? "partial" : "updated",
          total: writes.length === 1 ? 4 : 1,
          updated: 1,
          changed: 1,
          unchanged: 0,
          failed_ids: writes.length === 1 ? ["gone", "disputed", "missed"] : [],
        },
      });
    });
    await page.goto("http://explorer.test/ui/#/" + view);
    if (view === "explore")
      await page.getByText("Search library", { exact: true }).click();
    await page.getByLabel("Select all loaded results").check();
    const field = page.getByPlaceholder(
      view === "explore" ? "Tag name" : "Add tag...",
      { exact: true },
    );
    await field.fill("review");
    await field.press("Enter");
    const recover = page.getByRole("button", {
      name: "Select 1 missed memory",
    });
    await expect(recover).toBeEnabled();
    const result = page.locator(".mx-receipt [role=status]");
    await expect(result).toBeFocused();
    const boxes = page.locator(".memory-card input[type=checkbox]");
    await boxes.last().check();
    await expect(recover).toBeDisabled();
    await boxes.last().uncheck();
    await recover.press("Enter");
    await expect(field).toBeFocused();
    await expect(field).toHaveValue("review");
    await expect(boxes.first()).toBeChecked();
    await expect(boxes.last()).not.toBeChecked();
    expect(writes).toHaveLength(1);
    await field.press("Enter");
    await expect(page.locator(".mx-receipt")).toContainText(
      "1 added · 0 already tagged",
    );
    await expect(recover).toHaveCount(0);
    expect(writes[1]).toEqual({ ids: ["missed"], add_tags: ["review"] });
    await expect(result).toBeFocused();
    await page.getByRole("button", { name: "Dismiss tag result" }).press("Enter");
    await expect(page.getByRole("region", { name: "Library results" })).toBeFocused();
  });
}

test("an inconsistent tag receipt clears selection and never suggests replaying writes", async ({
  page,
}) => {
  await libraryShell(page);
  const memories = ["first", "second"].map((memory_id) => ({
    ...libraryTask,
    memory_id,
  }));
  let writes = 0;
  await page.route("**/memory/list?**", (r) =>
    r.fulfill({ json: { memories } }),
  );
  await page.route("**/memory/bulk", (r) => {
    writes++;
    return r.fulfill({
      json: {
        status: "updated",
        total: 2,
        updated: 1,
        changed: 1,
        unchanged: 0,
        failed_ids: ["second"],
      },
    });
  });
  await page.goto("http://explorer.test/ui/#/explore");
  await page.getByText("Search library", { exact: true }).click();
  const all = page.getByLabel("Select all loaded results");
  await all.check();
  const field = page.getByLabel("Tag for selected memories");
  await field.fill("unfinished");
  await field.press("Enter");
  await expect(page.getByRole("alert")).toContainText(
    "Tag update not confirmed",
  );
  await expect(all).not.toBeChecked();
  await expect(page.getByText(/Select .* missed memor/)).toHaveCount(0);
  await all.check();
  await expect(field).toHaveValue("");
  expect(writes).toBe(1);
});

for (const mode of ["changed", "ok", "access", "unknown"]) {
  test(`domain transfer uses the ledger owner, not the filer: ${mode}`, async ({
    page,
  }) => {
    const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
    const writes = [];
    const owner = { id: "canonical-owner", name: "Mira" };
    const targets = [
      { id: "first-peer", name: "Atlas" },
      { id: "second-peer", name: "Atlas" },
    ];
    await page.route("**/memory/list?**", (r) =>
      r.fulfill({ json: { memories: [libraryTask] } }),
    );
    await page.route("**/network/domain-transfer-review?domain=Design", (r) =>
      r.fulfill({ json: { domain: "Design", owner, targets } }),
    );
    await page.route("**/network/reassign-domain-ownership", (r) => {
      writes.push(r.request().postDataJSON());
      if (mode === "changed")
        return r.fulfill({
          status: 409,
          json: { code: "owner_changed", error: "ownership changed" },
        });
      return r.fulfill({
        json: {
          domain: "Design",
          source: owner.id,
          target: mode === "ok" ? "second-peer" : "first-peer",
          status: "ok",
          purged_grants: 2,
        },
      });
    });
    await page.setViewportSize({ width: 390, height: 820 });
    const button = (name) => page.getByRole("button", { name, exact: true });
    await button("Search library").click();
    await page.getByLabel("Select all loaded results").check();
    await page.getByText("Domain ownership", { exact: true }).click();
    const trigger = button("Review whole-domain transfer");
    await trigger.click();
    const dialog = page.getByRole("dialog");
    await expect(dialog).toContainText(owner.id);
    await page.keyboard.press("Escape");
    await expect(trigger).toBeFocused();
    await trigger.click();
    await dialog.getByText("second-peer").click();
    await expect(dialog).toContainText("including unselected records");
    await expect(dialog).not.toContainText("first-peer");
    expect(
      await dialog.evaluate((el) => el.scrollWidth <= el.clientWidth),
    ).toBe(true);
    expect(writes).toEqual([]);
    if (mode === "access") {
      await send("access");
      await expect(dialog).toHaveCount(0);
      await expect(trigger).toHaveCount(0);
      expect(writes).toEqual([]);
      return;
    }
    await button("Transfer whole domain").click();
    await expect(
      page.getByText(
        mode === "changed"
          ? /The domain owner changed/
          : mode === "ok"
            ? /Prior grants removed: 2/
            : /Transfer not confirmed/,
      ),
    ).toBeVisible();
    expect(writes).toEqual([
      {
        source_agent_id: "canonical-owner",
        target_agent_id: "second-peer",
        domain: "Design",
      },
    ]);
  });
}

test("exact board card reopens old work without guessing by title and returns to fresh history", async ({
  page,
}) => {
  const tasks = structuredClone(evidenceGraph);
  tasks.nodes[3].content = "Same title";
  tasks.nodes[0] = {
    ...tasks.nodes[3],
    id: "other",
    created_at: "2024-01-01T01:00:00Z",
  };
  const send = await liveShell(page, (r) => r.fulfill({ json: tasks }));
  const current = {
    memory_id: taskId,
    task_status: "done",
    assignee: "Mira",
    task_picked_up_by: "Mira",
    status_review: "a".repeat(64),
    changes: [],
  };
  let mode = "ok",
    reads = 0;
  const writes = [];
  await page.route(`**/tasks/${taskId}/ownership*`, (r) => {
    const card = r.request().url().endsWith("?card=true");
    if (!card) reads++;
    if (mode === "missing") return r.fulfill({ status: 404 });
    return r.fulfill({
      json: {
        ...current,
        memory_id: mode === "wrong" ? "other" : taskId,
        submitting_agent: "Lin",
        domain_tag: "Design",

        notices: [],
        ...(card
          ? {
              content: "[TASK] Same title · original details",
              provider: "codex",
              created_at: "2020-01-01T00:00:00Z",
            }
          : {}),
      },
    });
  });
  await page.route("**/tasks/*/transition", (r) => {
    writes.push(new URL(r.request().url()).pathname);
    return statusChange(r, current);
  });
  const button = (name) => page.getByRole("button", { name, exact: true });
  await page.getByRole("searchbox").fill("Same title");
  await button("Task ownership").click();
  await button("Open board card").click();
  const dialog = page.getByRole("dialog");
  await expect(dialog.locator(".kanban-card.status-done")).toContainText(
    "original details",
  );
  await expect(dialog).toContainText(taskId);
  await expect(dialog.getByText("Attributed to Mira").first()).toBeVisible();
  await page.setViewportSize({ width: 390, height: 820 });
  expect(await dialog.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await button("Change status").click();
  const change = page.locator(".mx-transition");
  await expect(change.locator('option[value="in_progress"]')).toHaveCount(0);
  await change.getByLabel("New status").selectOption("planned");
  await expect(change).toContainText("Reopens without an assignee");
  await button("Reopen as Planned").click();
  await expect(change).toContainText("Board updated.");
  await button("Back to card").click();
  await expect(button("Change status")).toBeFocused();
  await expect(dialog.locator(".kanban-card.status-planned")).toBeVisible();
  expect(writes).toEqual([`/v1/dashboard/tasks/${taskId}/transition`]);
  await button("Back to ownership").click();
  await expect(dialog.locator("dd").first()).toHaveText("Planned");
  expect(reads).toBe(2);
  await button("Open board card").click();
  await expect(dialog).toContainText("original details");
  mode = "wrong";
  await button("Refresh card").click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText("original details");
  mode = "missing";
  await button("Refresh card").click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog.locator(".kanban-card")).toHaveCount(0);
  await page.keyboard.press("Escape");
  await expect(page.getByRole("searchbox")).toHaveValue("Same title");
  mode = "ok";
  await button("Task ownership").click();
  await button("Open board card").click();
  await expect(dialog.locator(".kanban-card")).toBeVisible();
  await send("access");
  await expect(dialog).toHaveCount(0);
});

const handoffEvent = {
  sequence: "123",
  version: 4,
  recorded_at: "2026-01-05T00:00:00Z",
  operation: "assignment",
  prior_assignee: "Atlas",
  next_assignee: "Mira",
  prior_pickup: "",
  next_pickup: "",
  prior_status: "in_progress",
  next_status: "in_progress",
};

test("ownership, empty handoff results and direct cards retire on interruption", async ({ page }) => {
  await liveShell(page, (r) => r.fulfill({ json: evidenceGraph }));
  const current = {
    memory_id: taskId, submitting_agent: "Lin", domain_tag: "Design",
    task_status: "in_progress", assignee: "Mira", notices: [],
    changes: [handoffEvent], content: "[TASK] Private card details",
    created_at: "2026-01-01T00:00:00Z",
  };
  let denied = false;
  const writes = [];
  await page.route("**/tasks/*/**", (r) => {
    if (r.request().method() !== "GET") {
      writes.push(r.request().method());
      return r.abort();
    }
    return denied ? r.fulfill({ status: 403 }) : r.fulfill({ json: current });
  });
  await page.route("**/dashboard/pipeline?**", (r) => r.fulfill({ json: {
    items: [], has_more: false,
    participant: { agent_id: "Atlas", direction: "conversation", peer_id: "Mira" },
  } }));
  await page.getByText("Task ownership", { exact: true }).click();
  const d = page.locator("dialog.mx-evidence");
  const button = (name) => d.getByRole("button", { name, exact: true });
  const interrupt = () => page.evaluate(() => window.dispatchEvent(new Event("offline")));
  await expect(d).toContainText("Mira");
  await interrupt();
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Mira");
  await button("Try again").press("Enter");
  await button("Search handoff messages").press("Enter");
  await expect(d).toContainText("Atlas ↔ Mira");
  await interrupt();
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Atlas ↔ Mira");
  await button("Back to ownership").press("Enter");
  await button("Open board card").press("Enter");
  await expect(d).toContainText("Private card details");
  await page.evaluate(() => window.feed.onerror());
  await expect(button("Check task again")).toBeFocused();
  await expect(d).not.toContainText("Private card details");
  denied = true;
  await button("Check task again").press("Enter");
  await expect(d.getByRole("alert")).toContainText("unavailable");
  await expect(d).not.toContainText("Mira");
  expect(writes).toEqual([]);
});

test("ownership history requires a fresh review when the assignee changes", async ({ page }) => {
  await page.clock.install();
  await open(page, evidenceGraph);
  let assignee = "Mira";
  await page.route(`**/tasks/${taskId}/ownership`, (r) => r.fulfill({ json: {
    memory_id: taskId, submitting_agent: "Lin", domain_tag: "Design",
    task_status: "planned", assignee, notices: [],
  } }));
  await page.getByText("Task ownership", { exact: true }).click();
  const d = page.getByRole("dialog");
  await expect(d).toContainText("Mira");
  assignee = "Rivet";
  await page.clock.fastForward(15500);
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText(/Mira|Rivet/);
  await d.getByRole("button", { name: "Try again" }).click();
  await expect(d).toContainText("Rivet");
});

test("handoff message periods preserve delivery and text filters and reject missing or incorrect bounds", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 820 });
  await open(page, evidenceGraph);
  const at = "2026-01-05T00:00:00.123456789Z";
  const before = "2026-01-04T00:00:00.123456789Z";
  const after = "2026-01-06T00:00:00.123456789Z";
  await page.route(`**/tasks/${taskId}/ownership*`, (r) =>
    r.fulfill({
      json: {
        memory_id: taskId,
        domain_tag: "Design",
        submitting_agent: "Lin",
        task_status: "in_progress",
        content: "Review details",
        assignee: "Mira",
        changes: [{ ...handoffEvent, recorded_at: at }],
        notices: [],
      },
    }),
  );
  const calls = [];
  let invalid = "";
  await page.route("**/dashboard/pipeline?**", (r) => {
    const q = Object.fromEntries(new URL(r.request().url()).searchParams);
    calls.push(q);
    const { agent_id, peer_id, direction, sent_from, sent_before } = q;
    const participant = {
      agent_id,
      peer_id,
      direction,
      ...(invalid === "missing" ? {} : { sent_from, sent_before }),
    };
    return r.fulfill({
      json: {
        participant,
        status: q.status,
        has_more: false,
        items: [
          {
            from_agent: "Mira",
            to_agent: "Atlas",
            pipe_id: pipeId,
            status: "completed",
            created_at: invalid === "outside" ? sent_before : sent_from || at,
            payload: "Review " + taskId,
            result: "Ready for pickup",
          },
        ],
      },
    });
  });
  await page.getByText("Task ownership", { exact: true }).click();
  const d = page.getByRole("dialog");
  await d.getByText("Search handoff messages").click();
  const period = d.getByLabel("Sent around this change");
  await d.getByLabel("Delivery status").selectOption("completed");
  await d.getByRole("searchbox").fill("pickup");
  await d.getByRole("checkbox").check();
  for (const [choice, from, to] of [
    ["before", before, at],
    ["after", at, after],
  ]) {
    await period.selectOption(choice);
    await expect(period).toBeFocused();
    await expect(d.getByRole("searchbox")).toHaveValue("pickup");
    await expect(d.getByRole("checkbox")).toBeChecked();
    await expect(d.locator("summary")).toHaveCount(1);
    await expect(d).toContainText("End of this time range");
    expect(calls.at(-1)).toMatchObject({
      sent_from: from,
      sent_before: to,
      status: "completed",
      direction: "conversation",
      peer_id: "Mira",
    });
    expect(await d.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
      true,
    );
  }
  invalid = "outside";
  await period.selectOption("before");
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Ready for pickup");
  invalid = "missing";
  await d.getByRole("button", { name: "Try again" }).click();
  await expect.poll(() => calls.length).toBe(6);
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Ready for pickup");
});

test("handoff message search separates local participants from task ID references and rechecks access", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 820 });
  await open(page, evidenceGraph);
  const event = handoffEvent;
  let denied = false,
    revokeDuringSearch = false;
  const requests = [];
  await page.route(`**/tasks/${taskId}/ownership*`, (route) =>
    denied
      ? route.fulfill({ status: 403 })
      : route.fulfill({
          json: {
            memory_id: taskId,
            domain_tag: "Design",
            submitting_agent: "Lin",
            task_status: "in_progress",
            content: "Full review details",
            assignee: "Mira",
            changes: [event],
            notices: [],
          },
        }),
  );
  await page.route("**/dashboard/pipeline?**", (route) => {
    const params = new URL(route.request().url()).searchParams;
    requests.push(Object.fromEntries(params));
    const n = Number(params.get("cursor") || 0);
    const item = {
      from_agent: "Mira",
      to_agent: "Atlas",
      pipe_id: "pipe-001",
      payload: "Unrelated discussion",
      status: "completed",
      completion_kind: "closed_without_reply",
    };
    const items =
      n === 0
        ? [
            item,
            {
              ...item,
              pipe_id: "pipe-002",
              from_agent: "Mira-2",
              payload: taskId,
            },
            {
              ...item,
              pipe_id: "pipe-003",
              source_chain_id: "remote",
              payload: "Private remote conversation",
            },
            { ...item, pipe_id: "pipe-004", payload: taskId + "-extra" },
          ]
        : [
            {
              ...item,
              pipe_id: "older-" + n,
              from_agent: "Atlas",
              to_agent: "Mira",
              completion_kind: undefined,
              result: n === 2 ? `Final decision ${taskId}` : "Final decision",
            },
          ];
    const scoped = params.has("agent_id");
    const participant = scoped
      ? { agent_id: "Atlas", direction: "conversation", peer_id: "Mira" }
      : undefined;
    if (revokeDuringSearch) denied = true;
    return route.fulfill({
      json: {
        participant,
        items: scoped
          ? items.filter((m) => m.from_agent !== "Mira-2" && !m.source_chain_id)
          : items,
        has_more: n < 2,
        next_cursor: n < 2 ? String(n + 1) : "",
      },
    });
  });
  const dialog = page.getByRole("dialog");
  const button = (name) => dialog.getByRole("button", { name, exact: true });
  await page.getByText("Task ownership", { exact: true }).click();
  await button("Search handoff messages").click();
  await expect(dialog).toContainText("Atlas ↔ Mira");
  await expect(dialog.locator("summary")).toHaveCount(2);
  await expect(dialog).not.toContainText("Private remote");
  const first = dialog.locator("summary").first();
  await expect(first).toContainText("Participant match only");
  await expect(first).toContainText("Closed without reply");
  await first.press("Enter");
  await expect(dialog.getByText("Unrelated discussion").first()).toBeVisible();
  await dialog.getByRole("checkbox").check();
  await expect(dialog.locator("summary")).toHaveCount(0);
  await dialog.getByRole("searchbox").fill("Final decision");
  await button("Search older messages").click();
  await expect(dialog.locator("summary")).toHaveCount(1);
  await expect(first).toContainText("Message or reply mentions memory ID");
  await expect(first).not.toContainText("Closed without reply");
  expect(await dialog.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await first.press("Enter");
  const pair = {
    agent_id: "Atlas",
    direction: "conversation",
    peer_id: "Mira",
  };
  expect(requests).toEqual([
    { ...pair, history: "1", limit: "100" },
    { ...pair, history: "1", limit: "25", cursor: "1" },
    { ...pair, history: "1", limit: "25", cursor: "2" },
  ]);
  await button("Back to ownership").click();
  await expect(button("Search handoff messages")).toBeFocused();
  await button("Search task references").click();
  await expect(dialog.locator("summary")).toHaveCount(1);
  await expect(dialog.locator("summary")).toContainText("Mira-2");
  await expect(dialog.getByRole("checkbox")).toHaveCount(0);
  revokeDuringSearch = true;
  await button("Refresh records").click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText(taskId);
  await expect(dialog.locator("details")).toHaveCount(0);
});

test("paused delivery keeps checking an open completion and clears a changed claim", async ({
  page,
}) => {
  await page.clock.install();
  await open(page);
  const m = {
    pipe_id: pipeId,
    from_agent: "Atlas",
    to_agent: "Mira",
    status: "completed",
    created_at: "2026-01-01T00:00:00Z",
    completed_at: "2026-01-01T00:01:00Z",
    payload: "Inspect handoff",
  };
  await page.route("**/dashboard/pipeline?**", (r) =>
    r.fulfill({ json: { items: [m] } }),
  );
  let reads = 0;
  await page.route("**/dashboard/pipeline/*/completion", (r) =>
    r.fulfill({
      json: { ...m, claimed_by: ++reads > 2 ? "Replacement" : "Mira" },
    }),
  );
  await page.getByText("Search messages", { exact: true }).click();
  const d = page.getByRole("dialog");
  await d.getByText("Pause updates").click();
  await d.locator("summary").click();
  await d.getByText("Inspect completion").press("Enter");
  await expect(d).toContainText("Claimed by · Mira");
  await page.clock.fastForward(15500);
  await expect.poll(() => reads).toBe(2);
  await expect(
    d.getByRole("region", { name: "Local completion" }),
  ).toBeFocused();
  await page.clock.fastForward(15500);
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Replacement");
  await expect(d).not.toContainText("Inspect handoff");
  await page.clock.fastForward(31000);
  expect(reads).toBe(3);
});
test("local completion is checked on each inspection and keeps the search on return", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 820 });
  await open(page, graph);
  const m = {
    pipe_id: pipeId,
    from_agent: "Atlas",
    to_agent: "Mira",
    status: "completed",
    created_at: "2026-01-01T00:00:00Z",
    completed_at: "2026-01-01T00:01:00Z",
    payload: "Review findings",
    journal_id: taskId,
  };
  const j = {
    id: taskId,
    status: "committed",
    domain: "agent-pipeline",
    author: "sage-system",
    content_hash: "a".repeat(64),
    content: "Historical completion metadata",
  };
  await page.route("**/dashboard/pipeline?**", (route) =>
    route.fulfill({
      json: {
        items: [
          m,
          { ...m, pipe_id: "outbound", destination_chain_id: "elsewhere" },
          { ...m, pipe_id: "imported", source_chain_id: "elsewhere" },
        ],
      },
    }),
  );
  let reads = 0;
  await page.route(
    "**/dashboard/pipeline/" + pipeId + "/completion",
    (route) => {
      reads++;
      if (reads === 4) return route.fulfill({ status: 403 });
      return route.fulfill({
        json: {
          ...m,
          claimed_by: "Mira",
          journal:
            reads === 1 ? j : reads === 2 ? undefined : { ...j, id: "other" },
        },
      });
    },
  );
  await page.getByText("Search messages", { exact: true }).click();
  const dialog = page.getByRole("dialog");
  const button = (name) => dialog.getByRole("button", { name, exact: true });
  await dialog.getByRole("searchbox").fill("findings");
  for (const row of await dialog.locator("summary").all()) await row.click();
  const inspect = button("Inspect completion");
  await expect(inspect).toHaveCount(1);
  await inspect.press("Enter");
  const panel = dialog.getByRole("region", { name: "Local completion" });
  await expect(panel).toContainText(j.content);
  await expect(panel).toBeFocused();
  expect(await dialog.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await page.keyboard.press("Shift+Tab");
  await expect(button("Back to message")).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(inspect).toBeFocused();
  await expect(dialog.getByRole("searchbox")).toHaveValue("findings");
  await inspect.click();
  await expect(panel).toContainText("No committed journal available");
  await expect(dialog).not.toContainText(j.content);
  await button("Back to message").click();
  await inspect.click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText(m.payload);
  await button("Try again").click();
  await dialog.locator("summary").first().click();
  await inspect.click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText(m.payload);
  expect(reads).toBe(4);
});

test("delivery status follows the query across older pages and survives cancelled review", async ({
  page,
}) => {
  await open(page);
  const seen = [];
  await page.route("**/dashboard/pipeline?**", (r) => {
    const params = new URL(r.request().url()).searchParams;
    const n = Number(params.get("cursor"));
    seen.push(Object.fromEntries(params));
    return r.fulfill({
      json: {
        items: [
          {
            pipe_id: "example-" + n,
            status: params.get("status") || "claimed",
            payload: n === 2 ? "Review" : "Other",
          },
        ],
        status: params.get("status"),
        has_more: n < 2,
        next_cursor: n < 2 ? String(n + 1) : "",
      },
    });
  });
  await page.route("**/pipeline/recipients", (r) =>
    r.fulfill({
      json: { agents: [{ agent_id: "a", name: "Mira", provider: "test" }] },
    }),
  );
  await page.getByText("Search messages", { exact: true }).click();
  const status = page.getByLabel("Delivery status");
  const search = page.getByRole("dialog").getByRole("searchbox");
  await search.fill("Review");
  await status.selectOption("pending");
  await expect(status).toBeFocused();
  await expect(search).toHaveValue("Review");
  await page.getByText("Search older messages", { exact: true }).click();
  await expect(page.locator(".mx-evidence summary")).toHaveCount(1);
  expect(seen).toEqual([
    { history: "1", limit: "100" },
    { history: "1", limit: "100", status: "pending" },
    { history: "1", limit: "25", cursor: "1", status: "pending" },
    { history: "1", limit: "25", cursor: "2", status: "pending" },
  ]);
  const start = page.getByRole("button", { name: "New note" });
  await start.click();
  await page.getByLabel("Recipient").selectOption("a");
  await page.keyboard.press("Escape");
  await expect(start).toBeFocused();
  await expect(status).toHaveValue("pending");
  await expect(search).toHaveValue("Review");
  await expect(page.locator(".mx-evidence details")).toContainText("example-2");
});
for (const outcome of ["queued", "changed", "lost", "mismatch", "denied"]) {
  test(`operator note review: ${outcome}`, async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 730 });
    await open(page);
    await page.route("**/dashboard/pipeline?**", (r) =>
      r.fulfill({ json: { items: [], has_more: false } }),
    );
    const agents = ["a", "b"].map((c) => ({
      name: "Mira",
      provider: "codex",
      agent_id: c.repeat(64),
    }));
    let loads = 0;
    await page.route("**/pipeline/recipients", (r) =>
      r.fulfill({
        json: { agents: ++loads === 1 ? agents : agents.slice(0, 1) },
      }),
    );
    const sends = [];
    await page.route("**/pipeline/send", (r) => {
      sends.push(r.request().postDataJSON());
      if (outcome === "lost") return r.abort();
      if (outcome === "changed") return r.fulfill({ status: 409 });
      if (outcome === "denied") return r.fulfill({ status: 403 });
      return r.fulfill({
        status: 201,
        json: {
          status: "pending",
          pipe_id: "pipe-saved",
          to_agent: agents[outcome === "mismatch" ? 0 : 1].agent_id,
        },
      });
    });
    await page.getByText("Search messages", { exact: true }).click();
    await page.getByRole("button", { name: "New note" }).click();
    const note = page.locator(".mx-note");
    const btn = (name) => note.getByRole("button", { name, exact: true });
    await note.getByLabel("Recipient").selectOption(agents[1].agent_id);
    await note.locator("textarea").fill(" Please check <b>this</b> ");
    await btn("Review note").click();
    await expect(note).toContainText(agents[1].agent_id);
    await expect(note).toContainText("Please check <b>this</b>");
    expect(await note.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
      true,
    );
    await btn("Edit").click();
    await expect(note.getByLabel("Recipient")).toHaveValue(agents[1].agent_id);
    await btn("Review note").click();
    expect(sends).toEqual([]);
    await btn("Send note").evaluate((el) => {
      el.click();
      el.click();
    });
    if (outcome === "queued") {
      await expect(note).toContainText("Note queued");
      await expect(note).toContainText("pipe-saved");
      await page.route("**/dashboard/pipeline?**", (r) =>
        r.fulfill({
          json: {
            items: [
              {
                pipe_id: "pipe-saved",
                status: "claimed",
                from_agent: "operator",
                to_agent: agents[1].agent_id,
              },
              { pipe_id: "other", status: "pending", from_agent: "operator" },
            ],
            has_more: false,
          },
        }),
      );
      await btn("Find in history").click();
      await expect(page.getByRole("dialog").getByRole("searchbox")).toHaveValue(
        "pipe-saved",
      );
      await expect(page.locator(".mx-evidence summary")).toHaveCount(1);
      await expect(page.locator(".mx-evidence summary")).toContainText(
        "claimed",
      );
    } else if (outcome === "changed") {
      await btn("Reload agents").click();
      await expect(note.getByLabel("Recipient")).toHaveValue("");
      await expect(note.locator("textarea")).toHaveValue(
        " Please check <b>this</b> ",
      );
      await expect(btn("Review note")).toBeDisabled();
    } else
      await expect(note).toContainText(
        outcome === "denied" ? "Note not sent" : "Delivery unconfirmed",
      );
    await expect(btn("Send note")).toHaveCount(0);
    expect(sends).toEqual([
      {
        to_agent: agents[1].agent_id,
        reviewed_recipient: agents[1],
        intent: "note",
        payload: "Please check <b>this</b>",
      },
    ]);
  });
}

test("delivery monitor rechecks after reconnect and never replaces a draft, open evidence or older page", async ({
  page,
}) => {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  let reads = 0,
    total = 125,
    denied = false,
    status = "pending";
  await page.route("**/dashboard/pipeline/stats", (r) =>
    denied
      ? r.fulfill({ status: 403 })
      : r.fulfill({
          json: {
            scope: "visible_history",
            total,
            stats: { pending: total - 1, claimed: 1 },
          },
        }),
  );
  await page.route("**/dashboard/pipeline?**", (r) => {
    reads++;
    const old = new URL(r.request().url()).searchParams.has("cursor");
    return r.fulfill({
      json: {
        items: [
          {
            pipe_id: old ? "older" : "newer",
            from_agent: "Mira",
            to_agent: "Birch",
            payload: "Review",
            status,
          },
        ],
        has_more: !old,
        next_cursor: old ? "" : "more",
      },
    });
  });
  await page.route("**/pipeline/recipients", (r) =>
    r.fulfill({
      json: { agents: [{ name: "Mira", agent_id: "a", provider: "test" }] },
    }),
  );
  await page.getByText("Search messages", { exact: true }).click();
  const dialog = page.locator("dialog.mx-evidence");
  const totals = dialog.locator(".mx-totals");
  const row = dialog.locator("summary");
  const query = dialog.getByRole("searchbox");
  const btn = (name) => dialog.getByRole("button", { name, exact: true });
  await expect(totals).toContainText("125 retained");
  await expect(totals).toContainText("124 pending");
  await expect(dialog.getByLabel("Delivery status")).toHaveValue("");
  await query.fill("Review");
  status = "claimed";
  await page.evaluate(() => window.feed.onopen());
  await expect(row).toContainText("claimed");
  await expect(query).toHaveValue("Review");
  await expect(query).toBeFocused();
  await row.click();
  const prior = reads;
  status = "completed";
  total++;
  await send("pipeline_send", "pipeline_complete");
  await expect(totals).toContainText("126 retained");
  await expect(row).toContainText("claimed");
  await expect(dialog.locator("details[open]")).toHaveCount(1);
  await row.click();
  await btn("New note").click();
  await page.locator(".mx-note textarea").fill("Draft message");
  total++;
  await send("pipeline_complete");
  await expect(totals).toContainText("127 retained");
  await expect(page.locator(".mx-note textarea")).toHaveValue("Draft message");
  expect(reads).toBe(prior);
  await page.keyboard.press("Escape");
  await btn("Pause updates").click();
  await btn("Search older messages").click();
  await expect(dialog.locator("details")).toContainText("older");
  await expect(totals).toContainText("Updates paused");
  await btn("Resume updates").click();
  total++;
  await send("pipeline_send");
  await expect(totals).toContainText("128 retained");
  expect(reads).toBe(prior + 1);
  denied = true;
  await send("pipeline_send");
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(row).toHaveCount(0);
  await expect(totals).toHaveCount(0);
});

test("disconnect during an older search cancels late evidence and keeps the cursor across another failed retry", async ({
  page,
}) => {
  await open(page);
  let release;
  const wait = new Promise((resolve) => (release = resolve));
  const cursors = [];
  await page.route("**/dashboard/pipeline?**", async (r) => {
    const cursor = new URL(r.request().url()).searchParams.get("cursor");
    cursors.push(cursor);
    if (!cursor)
      return r.fulfill({
        json: {
          items: [{ pipe_id: "latest", payload: "Latest" }],
          has_more: true,
          next_cursor: "older",
        },
      });
    if (cursors.length === 2) {
      await wait;
      return r
        .fulfill({
          json: {
            items: [{ pipe_id: "stale", payload: "Stale evidence" }],
            has_more: false,
          },
        })
        .catch(() => {});
    }
    if (cursors.length === 3) return r.fulfill({ status: 503 });
    return r.fulfill({
      json: {
        items: [{ pipe_id: "verified", payload: "Fresh evidence" }],
        has_more: false,
      },
    });
  });
  await page.getByText("Search messages", { exact: true }).click();
  const d = page.locator("dialog.mx-evidence");
  await d.getByRole("searchbox").fill("evidence");
  await d.getByText("Search older messages", { exact: true }).click();
  await expect.poll(() => cursors.length).toBe(2);
  await page.evaluate(() => window.dispatchEvent(new Event("offline")));
  const retry = d.getByRole("button", { name: "Try again" });
  await expect(retry).toBeVisible();
  release();
  await retry.press("Enter");
  await expect.poll(() => cursors.length).toBe(3);
  await expect(retry).toBeVisible();
  await expect(d).not.toContainText("Stale evidence");
  await retry.press("Enter");
  await expect(d.getByRole("searchbox")).toHaveValue("evidence");
  await expect(d).toContainText("Fresh evidence");
  expect(cursors).toEqual([null, "older", "older", "older"]);
});

test("held history rechecks the exact older page while paused without replacing evidence", async ({
  page,
}) => {
  await page.clock.install();
  await open(page);
  const requests = [];
  let removed = false;
  const held = {
    pipe_id: "old",
    from_agent: "Atlas",
    payload: "Filed evidence",
    status: "completed",
  };
  await page.route("**/dashboard/pipeline?**", (r) => {
    const params = Object.fromEntries(new URL(r.request().url()).searchParams);
    requests.push(params);
    const older = params.cursor === "before";
    return r.fulfill({
      json: {
        status: params.status,
        items: older
          ? removed
            ? []
            : [held]
          : [{ ...held, pipe_id: "latest" }],
        has_more: !older,
        next_cursor: older ? "" : "before",
      },
    });
  });
  await page.getByText("Search messages", { exact: true }).click();
  const dialog = page.locator("dialog.mx-evidence");
  await dialog.getByLabel("Delivery status").selectOption("completed");
  await dialog.getByText("Pause updates").click();
  await dialog.getByRole("searchbox").fill("Filed");
  await dialog.getByText("Search older messages", { exact: true }).click();
  await dialog.locator("summary").press("Enter");
  await expect(dialog.locator("details[open]")).toContainText("Filed evidence");
  await page.clock.fastForward(15500);
  await expect.poll(() => requests.length).toBe(4);
  await expect(dialog.locator("summary")).toBeFocused();
  await expect(dialog.locator("details[open]")).toHaveCount(1);
  removed = true;
  await page.clock.fastForward(15500);
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText("Filed evidence");
  expect(requests.slice(2)).toEqual(
    Array(3).fill({
      history: "1",
      limit: "25",
      cursor: "before",
      status: "completed",
    }),
  );
  await dialog
    .getByRole("button", { name: "Try again", exact: true })
    .press("Enter");
  await expect(dialog.getByRole("searchbox")).toHaveValue("Filed");
  expect(requests.at(-1)).toEqual(requests[2]);
  await expect(dialog).toContainText("No messages remain on this older page");
  await expect(dialog.locator("details")).toHaveCount(0);
  await expect(dialog.getByLabel("Delivery status")).toHaveValue("completed");
});
test("disconnect removes held messages without destroying or sending the note draft", async ({
  page,
}) => {
  await liveShell(page, (r) => r.fulfill({ json: graph }));
  const writes = [];
  await page.route("**/dashboard/pipeline?**", (r) =>
    r.fulfill({
      json: {
        items: [
          {
            pipe_id: "held",
            from_agent: "Mira",
            payload: "Retained text",
            status: "pending",
          },
        ],
        has_more: false,
      },
    }),
  );
  await page.route("**/pipeline/recipients", (r) =>
    r.fulfill({
      json: { agents: [{ agent_id: "one", name: "Mira", provider: "test" }] },
    }),
  );
  await page.route("**/pipeline/send", (r) => {
    writes.push(r.request().method());
    return r.abort();
  });
  await page.getByText("Search messages", { exact: true }).click();
  const dialog = page.locator("dialog.mx-evidence");
  await dialog.locator("summary").click();
  await dialog.getByText("New note").click();
  const body = page.locator(".mx-note textarea");
  await body.fill("Not ready yet");
  await page.evaluate(() => window.feed.onerror());
  await expect(dialog.locator("details")).toHaveCount(0);
  await expect(dialog).not.toContainText("Retained text");
  await expect(body).toBeFocused();
  await expect(body).toHaveValue("Not ready yet");
  await page.keyboard.press("Escape");
  await expect(dialog.getByRole("heading")).toBeFocused();
  await expect(dialog.getByRole("alert")).toBeVisible();
  expect(writes).toEqual([]);
});
test("polling pauses, handles unverified totals and drops a late refresh on inspection", async ({
  page,
}) => {
  await page.clock.install();
  await open(page);
  let reads = 0,
    counts = 0;
  let unblock;
  const wait = new Promise((r) => {
    unblock = r;
  });
  await page.route("**/dashboard/pipeline/stats", (r) =>
    r.fulfill({
      json: {
        total: 444,
        stats: { pending: 444 },
        scope: ++counts === 1 ? "legacy" : "visible_history",
      },
    }),
  );
  await page.route("**/dashboard/pipeline?**", async (r) => {
    const n = ++reads;
    if (n === 2) await wait;
    return r.fulfill({
      json: {
        items: [
          // The passive check sees a new arrival alongside the held row.
          ...(n === 3
            ? [
                {
                  pipe_id: "arrival",
                  from_agent: "Mira",
                  payload: "Incoming",
                  status: "pending",
                },
              ]
            : []),
          {
            pipe_id: "msg",
            from_agent: "Mira",
            payload: "Version " + (n === 3 ? 1 : n),
            status: "pending",
          },
        ],
        has_more: false,
      },
    });
  });
  await page.getByText("Search messages", { exact: true }).click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toContainText("Totals unavailable");
  await expect(dialog).not.toContainText("444");
  await dialog.getByText("Pause updates").click();
  await page.clock.fastForward(12000);
  expect(reads).toBe(1);
  await dialog.getByText("Resume updates").click();
  await expect.poll(() => reads).toBe(2);
  await dialog.locator("summary").click();
  const returned = page.waitForResponse((r) => r.url().includes("/pipeline?"));
  unblock();
  await returned;
  await expect(dialog).toContainText("444 retained");
  await page.clock.fastForward(11000);
  await expect(dialog).toContainText("Totals and access checks continue");
  await expect.poll(() => reads).toBe(3);
  await expect(dialog).not.toContainText("Incoming");
  await expect(dialog.locator("details[open]")).toContainText("Version 1");
  await dialog.locator("summary").click();
  await dialog.getByRole("searchbox").focus();
  await page.clock.fastForward(11000);
  await expect(dialog.locator("details")).toContainText("Version 4");
});

test("delivery monitor updates a focused collapsed message without moving it for a new arrival", async ({
  page,
}) => {
  await page.clock.install();
  await open(page);
  let reads = 0;
  await page.route("**/dashboard/pipeline?**", (r) => {
    reads++;
    return r.fulfill({
      json: {
        items: [
          ...(reads >= 3
            ? [{ pipe_id: "arrival", from_agent: "Mira", status: "pending" }]
            : []),
          {
            pipe_id: "original",
            from_agent: "Atlas",
            status: reads === 1 ? "pending" : "claimed",
          },
        ],
        has_more: false,
      },
    });
  });
  await page.getByText("Search messages", { exact: true }).click();
  const dialog = page.getByRole("dialog");
  const summary = dialog.locator("summary").filter({ hasText: "Atlas" });
  await expect(summary).toContainText("pending");
  await summary.press("Enter");
  await summary.press("Enter");
  await page.clock.fastForward(10500);
  await expect(summary).toContainText("claimed");
  await expect(summary).toBeFocused();
  await page.clock.fastForward(10500);
  await expect(dialog).toContainText("Reading in place");
  await expect(dialog.locator("summary")).toHaveCount(1);
  await expect(summary).toBeFocused();
  await dialog.getByRole("searchbox").focus();
  await page.clock.fastForward(10500);
  await expect(dialog.locator("summary")).toHaveCount(2);
});

test("agent history preserves direction, identity, keyboard return and remote provenance across pages", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 800 });
  await open(page);
  await page.route("**/network/synapses", (r) => r.fulfill({ json: channels }));
  await page.route("**/memory/engrams?**", (r) =>
    r.fulfill({ json: { agent_id: "Lin", engrams: [] } }),
  );
  const requests = [];
  let failure = "";
  await page.route("**/dashboard/pipeline?**", (r) => {
    const params = Object.fromEntries(new URL(r.request().url()).searchParams);
    requests.push(params);
    const sent = params.direction === "sent";
    const m = {
      pipe_id: "msg-" + (params.cursor || "first"),
      from_agent: sent ? "Lin" : "Mira",
      to_agent: sent ? "Mira" : "Lin",
      status: "pending",
      created_at: "2026-01-03T01:00:00Z",
      expires_at: "2026-01-04T01:00:00Z",
      payload: params.cursor ? "Previous evaluation" : "Review notes",
      ...(sent
        ? { destination_chain_id: "North", to_name: "Local lookalike" }
        : {
            source_chain_id: "South",
            source_pipe_id: "original-4",
            from_name: "Local lookalike",
          }),
    };
    if (failure === "wrong side") m.source_chain_id = "Remote Lin";
    if (failure === "lookalike") m.from_agent = "Lin2";
    if (failure === "denied") return r.fulfill({ status: 403 });
    return r.fulfill({
      json: {
        status: params.status,
        participant:
          failure === "legacy"
            ? undefined
            : { agent_id: "Lin", direction: params.direction },
        items: [m],
        has_more: !params.cursor,
        next_cursor: params.cursor ? "" : "more",
      },
    });
  });
  await page.getByText("Agent connections", { exact: true }).click();
  const panel = page.locator(".mx-channels"),
    dialog = page.locator(".mx-evidence:not(.mx-channels)");
  const sent = panel.getByRole("button", { name: "Sent messages" });
  await sent.press("Enter");
  await expect(dialog.locator("summary")).toContainText("Sent to chain North");
  await expect(dialog).not.toContainText("Local lookalike");
  await expect(dialog.locator(".mx-totals")).toHaveCount(0);
  await expect(dialog.getByText("New note")).toHaveCount(0);
  await dialog.getByRole("searchbox").fill("North previous");
  await dialog.getByLabel("Delivery status").selectOption("pending");
  await expect(dialog.getByLabel("Delivery status")).toBeFocused();
  await dialog.getByText("Search older messages").click();
  await dialog.locator("summary").click();
  await expect(dialog).toContainText("Previous evaluation");
  await expect(dialog).toContainText("Delivery deadline");
  expect(requests).toEqual([
    { history: "1", limit: "100", agent_id: "Lin", direction: "sent" },
    {
      history: "1",
      limit: "100",
      agent_id: "Lin",
      direction: "sent",
      status: "pending",
    },
    {
      history: "1",
      status: "pending",
      limit: "25",
      agent_id: "Lin",
      direction: "sent",
      cursor: "more",
    },
  ]);
  await page.keyboard.press("Escape");
  await expect(sent).toBeFocused();
  await expect(panel.getByLabel("Inspect agent", { exact: true })).toHaveValue(
    "Lin",
  );
  await panel.getByText("Received messages").click();
  await dialog.locator("summary").click();
  await expect(dialog).toContainText("Received from chain South");
  await expect(dialog).toContainText("Source message ID · original-4");
  await expect(dialog).not.toContainText("Local lookalike");
  expect(await dialog.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await dialog.getByText("Close", { exact: true }).click();
  for (failure of ["wrong side", "lookalike", "legacy", "denied"]) {
    await sent.click();
    await expect(dialog.getByRole("alert")).toBeVisible();
    await expect(dialog).not.toContainText("Review notes");
    await dialog.getByText("Close", { exact: true }).click();
  }
});
test("hiding a sent-history retry discards late rows and preserves the exact older page", async ({ page }) => {
  await open(page);
  await page.route("**/network/synapses", r => r.fulfill({ json: channels }));
  await page.route("**/memory/engrams?**", r => r.fulfill({ json: { agent_id: "Lin", engrams: [] } }));
  const participant = { agent_id: "Lin", direction: "sent" };
  const older = [];
  const row = { pipe_id: "one", from_agent: "Lin", to_agent: "Mira", status: "pending", payload: "Review item" };
  await page.route("**/dashboard/pipeline?**", r => {
    const params = Object.fromEntries(new URL(r.request().url()).searchParams);
    const base = { participant, status: params.status };
    if (!params.cursor) return r.fulfill({ json: {
      ...base, items: [row], has_more: true, next_cursor: "older",
    } });
    older.push(params);
    if (older.length === 1) return r.fulfill({ status: 503 });
    if (older.length === 2) return r.fulfill({ json: {
      ...base, items: [{ ...row, pipe_id: "withdrawn", payload: "Review withdrawn" }], has_more: false,
    } });
    return r.fulfill({ json: { ...base, items: [], has_more: false } });
  });
  await page.getByText("Agent connections", { exact: true }).click();
  await page.getByRole("button", { name: "Sent messages" }).click();
  const dialog = page.locator(".mx-evidence:not(.mx-channels)");
  await dialog.getByLabel("Delivery status").selectOption("pending");
  await dialog.getByRole("searchbox").fill("Review");
  await dialog.getByText("Search older messages", { exact: true }).click();
  const retry = dialog.getByRole("button", { name: "Try again" });
  // Hold a fully decoded reply. Aborting fetch alone cannot stop this
  // late result from reaching the consumer after the window is visible.
  await page.evaluate(() => {
    const original = window.fetch;
    window.fetch = async (...args) => {
      const response = await original(...args);
      if (!response.url.includes("/dashboard/pipeline?")) return response;
      window.fetch = original;
      const read = response.json.bind(response);
      response.json = async () => {
        const data = await read();
        await new Promise(resolve => { window.finishOlderRead = resolve; });
        return data;
      };
      return response;
    };
  });
  await retry.press("Enter");
  await page.waitForFunction(() => !!window.finishOlderRead);
  await page.evaluate(() => {
    Object.defineProperty(document, "hidden", { configurable: true, value: true });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await expect(dialog.getByRole("alert")).toContainText("window was hidden");
  await page.evaluate(() => {
    delete document.hidden;
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await expect(dialog.locator("details")).toHaveCount(0);
  await expect(retry).toBeVisible();
  await retry.press("Enter");
  await expect(dialog).toContainText("No messages remain on this older page");
  await page.evaluate(async () => {
    window.finishOlderRead();
    await new Promise(requestAnimationFrame);
  });
  await expect(dialog).toContainText("No messages remain on this older page");
  await expect(dialog.getByRole("searchbox")).toHaveValue("Review");
  await expect(dialog.getByLabel("Delivery status")).toHaveValue("pending");
  await expect(dialog).not.toContainText("Review withdrawn");
  expect(older).toEqual(Array(3).fill({
    ...participant, history: "1", limit: "25", cursor: "older", status: "pending",
  }));
});

test("an unavailable older sent page offers a fresh start without widening scope", async ({ page }) => {
  await open(page);
  await page.route("**/network/synapses", r => r.fulfill({ json: channels }));
  await page.route("**/memory/engrams?**", r => r.fulfill({ json: { agent_id: "Lin", engrams: [] } }));
  const requests = [];
  await page.route("**/dashboard/pipeline?**", r => {
    const params = Object.fromEntries(new URL(r.request().url()).searchParams);
    requests.push(params);
    if (params.cursor) return r.fulfill({ status: 400 });
    return r.fulfill({ json: {
      participant: { agent_id: "Lin", direction: "sent" },
      status: params.status, has_more: true, next_cursor: "older",
      items: [{ pipe_id: "latest", from_agent: "Lin", to_agent: "Mira", status: "pending",
        payload: requests.length === 1 ? "Review original" : "Review updated" }],
    } });
  });
  await page.getByText("Agent connections", { exact: true }).click();
  await page.getByRole("button", { name: "Sent messages" }).click();
  const dialog = page.locator(".mx-evidence:not(.mx-channels)");
  await dialog.getByLabel("Delivery status").selectOption("pending");
  await dialog.getByRole("searchbox").fill("Review");
  await dialog.getByText("Search older messages", { exact: true }).click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog.locator("details")).toHaveCount(0);
  await dialog.getByRole("button", { name: "Newest messages" }).press("Enter");
  await expect(dialog.getByRole("searchbox")).toHaveValue("Review");
  await expect(dialog.getByLabel("Delivery status")).toHaveValue("pending");
  await expect(dialog.locator("details")).toHaveCount(1);
  expect(requests.at(-1)).toEqual({
    history: "1", limit: "100", agent_id: "Lin", direction: "sent", status: "pending",
  });
});

test("agent withdrawal closes directional history even when a page is in flight", async ({
  page,
}) => {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  const roster = structuredClone(channels);
  await page.route("**/network/synapses", (r) => r.fulfill({ json: roster }));
  await page.route("**/memory/engrams?**", (r) =>
    r.fulfill({ json: { agent_id: "Lin", engrams: [] } }),
  );
  let pending;
  await page.route("**/dashboard/pipeline?**", (r) => {
    pending = r;
  });
  await page.getByText("Agent connections", { exact: true }).click();
  await page.getByText("Received messages", { exact: true }).click();
  await expect.poll(() => !!pending).toBe(true);
  roster.neurons = roster.neurons.filter((a) => a.agent_id !== "Lin");
  await send("connectome");
  await expect(page.locator(".mx-evidence:not(.mx-channels)")).toHaveCount(0);
  await pending.fulfill({
    json: {
      participant: { agent_id: "Lin", direction: "received" },
      items: [
        {
          pipe_id: "late",
          to_agent: "Lin",
          from_agent: "Mira",
          payload: "Removed agent evidence",
        },
      ],
      has_more: false,
    },
  });
  await expect(page.locator(".mx-directory")).toBeVisible();
  await expect(page.locator("body")).not.toContainText(
    "Removed agent evidence",
  );
});

test("new task verifies the committed ID across delayed reads and duplicate titles without resubmitting", async ({
  page,
}) => {
  const view = structuredClone(evidenceGraph);
  view.nodes[3].content = "Check results";
  const send = await liveShell(page, (r) => r.fulfill({ json: view }));
  const created = "e2daf0ed-a514-4e37-9e47-bfabd534bc3d";
  const writes = [],
    reads = [];
  let mode = "missing";
  await page.route("**/dashboard/tasks", (r) => {
    writes.push(r.request().postDataJSON());
    return r.fulfill({
      status: 502,
      json: {
        code: "task_commit_unconfirmed",
        memory_id: created,
        submitting_agent: "Robin",
        domain: "Design",
      },
    });
  });
  await page.route("**/tasks/*/ownership*", (r) => {
    reads.push(new URL(r.request().url()).pathname);
    if (mode === "missing") return r.fulfill({ status: 404 });
    return r.fulfill({
      json: {
        memory_id: mode === "wrong" ? taskId : created,
        domain_tag: "Design",
        submitting_agent: mode === "author" ? "Lin" : "Robin",
        task_status: "planned",
        content: mode === "text" ? "[TASK] Different" : "[TASK] Check results",
        assignee: "",
        notices: [],
        created_at: "2026-01-04T10:00:00Z",
      },
    });
  });
  const btn = (name) => page.getByRole("button", { name, exact: true });
  const start = btn("New task");
  await page.getByLabel("Domain", { exact: true }).selectOption("Design");
  await page.getByRole("searchbox").fill("Check results");
  await start.press("Enter");
  const dialog = page.getByRole("dialog");
  const desc = dialog.getByLabel("Task description");
  await expect(desc).toBeFocused();
  await expect(dialog.getByLabel("Domain")).toHaveValue("Design");
  await expect(btn("Review task")).toBeDisabled();
  await desc.fill("  Check results  ");
  await btn("Review task").click();
  await expect(dialog).toContainText("Design · Planned");
  await btn("Edit").click();
  await expect(desc).toHaveValue("  Check results  ");
  await btn("Review task").click();
  expect(writes).toEqual([]);
  await btn("Create task").evaluate((el) => {
    el.click();
    el.click();
  });
  await expect(dialog).toContainText("Confirmation pending");
  await expect(dialog).toContainText(created);
  for (mode of ["wrong", "author", "text"]) {
    const count = reads.length;
    await btn("Check again").click();
    await expect.poll(() => reads.length).toBe(count + 1);
    await expect(dialog).toContainText("Confirmation pending");
    await expect(btn("Open board card")).toHaveCount(0);
  }
  mode = "ready";
  await btn("Check again").click();
  await btn("Open board card").click();
  await expect(dialog.locator(".kanban-card")).toContainText("Check results");
  await expect(dialog).toContainText(created);
  await expect(dialog).not.toContainText(taskId);
  expect(new Set(reads)).toEqual(
    new Set(["/v1/dashboard/tasks/" + created + "/ownership"]),
  );
  expect(writes).toEqual([{ content: "Check results", domain: "Design" }]);
  await page.keyboard.press("Escape");
  await expect(start).toBeFocused();
  await expect(page.getByRole("searchbox")).toHaveValue("Check results");
  await expect(page.locator("aside")).toContainText(taskId);
  await start.click();
  await desc.fill("Private draft");
  await send("access");
  await expect(dialog).toHaveCount(0);
  await expect(page.locator("body")).not.toContainText("Private draft");
});
for (const outcome of ["proposed", "denied", "lost", "rejected", "stopping"]) {
  test(`empty map task review: ${outcome}`, async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 740 });
    await open(page, { nodes: [], edges: [], continuation_required: true });
    let posts = 0,
      pending;
    await page.route("**/dashboard/tasks", (r) => {
      posts++;
      if (outcome === "stopping") {
        pending = r;
        return;
      }
      if (outcome === "lost") return r.abort();
      if (outcome === "denied") return r.fulfill({ status: 403 });
      if (outcome === "rejected")
        return r.fulfill({ status: 502, json: { code: "task_not_created" } });
      return r.fulfill({
        status: 201,
        json: {
          memory_id: taskId,
          domain: "general",
          submitting_agent: "Robin",
          task_status: "planned",
        },
      });
    });
    await page.route("**/tasks/*/ownership*", (r) =>
      r.fulfill({ status: 404 }),
    );
    const btn = (name) => page.getByRole("button", { name, exact: true });
    await btn("New task").click();
    const d = page.getByRole("dialog");
    await d.getByLabel("Task description").fill("Draft <em>one</em>");
    await btn("Review task").click();
    await expect(d).toContainText("Draft <em>one</em>");
    expect(await d.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
      true,
    );
    await btn("Create task").click();
    if (outcome === "stopping") {
      await expect.poll(() => !!pending).toBe(true);
      await btn("Stop waiting").click();
      await pending.abort();
    }
    await expect(d.getByRole("heading")).toHaveText(
      {
        stopping: "Submission unconfirmed",
        proposed: "Confirmation pending",
        denied: "Access denied",
        lost: "Submission unconfirmed",
        rejected: "Task not created",
      }[outcome],
    );
    await expect(btn("Create task")).toHaveCount(0);
    await expect(btn("Open board card")).toHaveCount(0);
    if (outcome === "rejected") {
      await btn("Edit task").click();
      await expect(d.getByLabel("Task description")).toHaveValue(
        "Draft <em>one</em>",
      );
    }
    expect(posts).toBe(1);
  });
}
const boardTask = {
  memory_id: taskId,
  domain_tag: "Design",
  content: "[TASK] Review Atlas",
  provider: "Codex",
  submitting_agent: "Aster",
  assignee: "Birch",
  memory_status: "committed",
  task_status: "",
  created_at: "2023-01-01T00:00:00Z",
  notices: [],
};
test("board verifies approval without losing focus or trusting a block as evidence", async ({ page }) => {
  const send = await liveShell(page, r => r.fulfill({ json: graph }));
  const task = { ...boardTask, task_status: "planned", memory_status: "proposed" };
  let reads = 0;
  await page.route("**/dashboard/tasks?all=true&limit=500", r => {
    reads++;
    return r.fulfill({ json: { tasks: [task], total: 1 } });
  });
  await page.getByRole("button", { name: "Task board", exact: true }).click();
  const board = page.locator(".mx-task-board");
  const search = board.getByRole("searchbox");
  await search.fill("Atlas");
  await send("block", "block", "block");
  await expect.poll(() => reads).toBeGreaterThan(1);
  const inspect = board.getByText("View ownership");
  await expect(inspect).toHaveCount(0);
  await expect(board.locator("article")).toContainText("Memory awaiting approval");
  task.memory_status = "committed";
  await expect(inspect).toBeVisible({ timeout: 6000 });
  await expect(search).toHaveValue("Atlas");
  await expect(search).toBeFocused();
  await expect(board.locator(".mx-board-count")).not.toContainText("awaiting approval");
  const settled = reads;
  await send("block", "block");
  await page.clock.install();
  await page.clock.fastForward(30000);
  expect(reads).toBe(settled);
});

test("a quiet board backs off, then coalesces block bursts to recheck a late approval", async ({ page }) => {
  const send = await liveShell(page, r => r.fulfill({ json: graph }));
  await page.clock.install();
  const pending = { ...boardTask, memory_status: "proposed" };
  let reads = 0;
  await page.route("**/dashboard/tasks?all=true&limit=500", r => {
    reads++;
    return r.fulfill({ json: { tasks: [{ ...pending, content: "[TASK] Snapshot " + reads }], total: 1 } });
  });
  await page.getByRole("button", { name: "Task board", exact: true }).click();
  const board = page.locator(".mx-task-board");
  const card = board.locator("article");
  await expect(card).toContainText("Snapshot 1");
  for (let i = 2; i <= 5; i++) {
    await page.clock.fastForward(10000);
    await expect(card).toContainText("Snapshot " + i);
  }
  await page.clock.fastForward(60000);
  await expect(card).toContainText("Memory awaiting approval");
  expect(reads).toBe(5);
  pending.memory_status = "committed";
  await send(...Array(30).fill("block"));
  await page.clock.fastForward(2500);
  await expect(card.getByText("View ownership")).toBeVisible();
  expect(reads).toBe(6);
});

test("board stops approval checks after access denial and on close", async ({ page }) => {
  const send = await liveShell(page, r => r.fulfill({ json: graph }));
  await page.clock.install();
  let reads = 0;
  const pending = { ...boardTask, memory_status: "proposed" };
  await page.route("**/dashboard/tasks?all=true&limit=500", r =>
    ++reads === 2 ? r.fulfill({ status: 403 }) :
      r.fulfill({ json: { tasks: [pending], total: 1 } }),
  );
  const open = page.getByRole("button", { name: "Task board", exact: true });
  await open.click();
  const board = page.locator(".mx-task-board");
  await expect(board.locator("article")).toBeVisible();
  await page.clock.fastForward(1500);
  await expect(board.getByRole("alert")).toContainText("don’t have access");
  await expect(board.locator("article")).toHaveCount(0);
  await send("block");
  await page.clock.fastForward(30000);
  expect(reads).toBe(2);
  await board.getByText("Refresh board").click();
  await expect(board.locator("article")).toBeVisible();
  await board.getByRole("button", { name: "Close", exact: true }).click();
  await expect(board).toHaveCount(0);
  await send("block");
  await page.clock.fastForward(30000);
  expect(reads).toBe(3);
});

test("board separates ledger state from work status, uses transition time and retains the exact filtered row", async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 780 });
  await liveShell(page, (r) => r.fulfill({ json: graph }));
  const tasks = [
    boardTask,
    {
      ...boardTask,
      memory_id: "recent",
      task_status: "done",
      task_picked_up_by: "Juniper",
      task_status_updated_at: new Date().toISOString(),
      assignee: "",
    },
    {
      ...boardTask,
      memory_id: "older",
      task_status: "dropped",
      provider: "",
      domain_tag: "Notes",
    },
    {
      ...boardTask,
      memory_id: "proposal",
      task_status: "planned",
      submitting_agent: "Cedar",
      memory_status: "proposed",
    },
  ];
  await page.route("**/dashboard/tasks?all=true&limit=500", (r) =>
    r.fulfill({ json: { tasks, total: tasks.length } }),
  );
  await page.route("**/tasks/*/ownership*", (r) =>
    r.fulfill({ json: boardTask }),
  );
  const launch = page.getByRole("button", { name: "Task board", exact: true });
  await launch.click();
  const board = page.locator(".mx-task-board");
  const rows = board.locator("article");
  await expect(rows).toHaveCount(3);
  await expect(rows.nth(1)).toContainText("recent");
  await expect(rows.nth(1)).toContainText("Attributed to Juniper");
  await board
    .getByLabel("Assignee or attribution")
    .selectOption({ label: "Juniper" });
  await expect(rows).toHaveCount(1);
  await board.getByText("Reset filters").click();
  await board.getByRole("searchbox").fill("juniper");
  await expect(rows).toHaveCount(1);
  await expect(rows).not.toContainText("Completed by");
  await board.getByText("Reset filters").click();
  await expect(rows.last()).toContainText("Memory awaiting approval");
  await expect(rows.last()).toContainText("Refresh board");
  await expect(rows.last().getByRole("button")).toHaveCount(0);
  Object.assign(tasks.at(-1), {
    task_status: "done",
    task_status_updated_at: new Date().toISOString(),
  });
  const refreshBoard = board.getByRole("button", { name: "Refresh board" });
  await refreshBoard.click();
  await expect(rows.last()).toContainText("Done describes the work, not the approval");
  await expect(rows.last().getByRole("button")).toHaveCount(0);
  tasks.at(-1).memory_status = "committed";
  await refreshBoard.click();
  await expect(rows.last().getByRole("button", { name: "View ownership" })).toBeVisible();
  await expect(rows.last()).not.toContainText("awaiting approval");
  expect(await board.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await board.getByRole("checkbox").check();
  await expect(rows).toHaveCount(4);
  await board.getByLabel("Provider").selectOption({ label: "No provider" });
  await expect(rows).toHaveCount(1);
  await expect(rows).toContainText("older");
  await board.getByText("Reset filters").click();
  await board.getByLabel("Assignee").selectOption({ label: "Birch" });
  await board.getByLabel("Filed by").selectOption({ label: "Aster" });
  await board.getByLabel("Domain").selectOption({ label: "Design" });
  await board.getByRole("button", { name: /Needs status/ }).click();
  await board.getByRole("searchbox").fill("review atlas");
  await expect(rows).toHaveCount(1);
  const inspect = rows.getByRole("button");
  await inspect.focus();
  await page.keyboard.press("Enter");
  await board.getByText("Open board card").click();
  await expect(board.locator(".mx-board-card")).toContainText(taskId);
  await expect(board.locator(".mx-board-card h3")).toHaveText("Needs status");
  await page.keyboard.press("Escape");
  await expect(inspect).toBeFocused();
  await expect(board.getByRole("searchbox")).toHaveValue("review atlas");
  await expect(rows).toHaveCount(1);
  await page.keyboard.press("Escape");
  await expect(launch).toBeFocused();
});

function statusChange(route, row) {
  const { task_status } = route.request().postDataJSON();
  const next =
    ["done", "dropped"].includes(row.task_status) && task_status === "planned"
      ? ""
      : row.assignee;
  row.changes = [
    {
      sequence: "15",
      recorded_at: new Date().toISOString(),
      version: 1,
      operation: "board_status",
      prior_status: row.task_status,
      next_status: task_status,
      prior_pickup: row.task_picked_up_by,
      next_pickup: row.task_picked_up_by,
      prior_assignee: row.assignee,
      next_assignee: next,
    },
  ];
  Object.assign(row, {
    task_status,
    assignee: next,
    status_review: "b".repeat(64),
  });
  return route.fulfill({
    json: { memory_id: row.memory_id, task_status, sequence: "15" },
  });
}
test("classifying an older task verifies the status and reloads the board", async ({
  page,
}) => {
  await liveShell(page, (r) => r.fulfill({ json: graph }));
  const row = {
    ...boardTask,
    task_picked_up_by: "",
    changes: [],
    status_review: "a".repeat(64),
  };
  const changes = [];
  await page.route("**/dashboard/tasks?all=true&limit=500", (r) =>
    r.fulfill({ json: { tasks: [row], total: 1 } }),
  );
  await page.route("**/tasks/*/ownership*", (r) => r.fulfill({ json: row }));
  await page.route("**/tasks/" + taskId + "/transition", (r) => {
    changes.push(r.request().postDataJSON());
    return statusChange(r, row);
  });
  await page.getByRole("button", { name: "Task board", exact: true }).click();
  const board = page.locator(".mx-task-board");
  await board.getByText("View ownership").click();
  await board.getByText("Open board card").click();
  await board.getByText("Change status").click();
  await board.getByLabel("New status").selectOption("planned");
  await board.getByText("Move to Planned").click();
  await expect(board.locator(".mx-transition")).toContainText(
    "Status verified",
  );
  await board.getByText("Back to card").click();
  await expect(board.locator(".mx-board-card h3")).toHaveText("Planned");
  await page.keyboard.press("Escape");
  await expect(board.locator("article strong")).toHaveText("Planned");
  expect(changes).toEqual([
    { task_status: "planned", status_review: "a".repeat(64) },
  ]);
});
test("board clears a pending read on disconnect and rechecks access before showing tasks", async ({ page }) => {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  await page.evaluate(() => window.feed.onopen());
  let late, reads = 0;
  const reply = (route, task) => route.fulfill({ json: { tasks: [task], total: 1 } });
  await page.route("**/dashboard/tasks?all=true&limit=500", (route) => {
    switch (++reads) {
      case 1: return reply(route, boardTask);
      case 2: late = route; return;
      case 3: return route.fulfill({ status: 401 });
      case 4: return route.fulfill({ status: 503 });
      default: return reply(route, { ...boardTask, content: "[TASK] New scope" });
    }
  });
  await page.route("**/tasks/*/ownership*", (r) => r.fulfill({ json: boardTask }));
  await page.getByRole("button", { name: "Task board", exact: true }).press("Enter");
  const board = page.locator(".mx-task-board");
  const refresh = board.getByRole("button", { name: "Refresh board" });
  await board.getByRole("searchbox").fill("Atlas");
  await board.getByText("View ownership").press("Enter");
  await expect(board.getByText("Open board card")).toBeVisible();
  await send("task");
  await expect.poll(() => !!late).toBe(true);
  await page.evaluate(() => window.feed.onerror());
  await expect(board.getByRole("alert")).toContainText("Live updates stopped");
  await expect(refresh).toBeFocused();
  await expect(board.locator("dialog,article,input")).toHaveCount(0);
  await late.fulfill({ json: { tasks: [boardTask], total: 1 } });
  await send("task");
  await page.evaluate(() => window.feed.onopen());
  await expect(board.getByRole("alert")).toContainText("Sign in");
  await refresh.press("Enter");
  await expect(board.getByRole("alert")).toContainText("Check your connection");
  await refresh.press("Enter");
  await expect(board.locator("article")).toContainText("New scope");
  await expect(board.getByRole("searchbox")).toHaveValue("");
  await expect(board).not.toContainText("Review Atlas");
});

test("board refresh drops denied rows, closes evidence and ignores a late feed after access changes", async ({
  page,
}) => {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  let mode = "ready",
    late;
  await page.route("**/dashboard/tasks?all=true&limit=500", (r) => {
    if (mode === "hold") {
      late = r;
      return;
    }
    if (mode === "denied") return r.fulfill({ status: 403 });
    return r.fulfill({ json: { tasks: [boardTask], total: 1 } });
  });
  await page.route("**/tasks/*/ownership*", (r) =>
    r.fulfill({ json: boardTask }),
  );
  await page.getByRole("button", { name: "Task board", exact: true }).click();
  const board = page.locator(".mx-task-board");
  await board.getByText("View ownership").click();
  await expect(board.getByText("Open board card")).toBeVisible();
  mode = "denied";
  await send("task");
  await expect(board.getByRole("alert")).toContainText("don’t have access");
  await expect(board).not.toContainText("Review Atlas");
  mode = "ready";
  await board.getByText("Refresh board").click();
  await expect(board.locator("article")).toHaveCount(1);
  mode = "hold";
  await send("task");
  await expect.poll(() => !!late).toBe(true);
  await send("access");
  await expect(board).toHaveCount(0);
  await late.fulfill({ json: { tasks: [boardTask], total: 1 } });
  await expect(page.locator("body")).not.toContainText("Review Atlas");
});
async function filteredBoard(page) {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  const rows = ["first", "hidden", "last", "older"].map((memory_id, i) => ({
    ...boardTask,
    memory_id,
    domain_tag: i === 1 ? "Private" : "Design",
    task_status: "done",
    task_status_updated_at:
      i === 3 ? boardTask.created_at : new Date().toISOString(),
  }));
  await page.route("**/dashboard/tasks?all=true&limit=500", (r) =>
    r.fulfill({ json: { tasks: rows, total: rows.length } }),
  );
  await page.route("**/tasks/*/ownership*", (r) =>
    r.fulfill({
      json: rows.find((t) =>
        r
          .request()
          .url()
          .includes("/" + t.memory_id + "/"),
      ),
    }),
  );
  await page.route("**/memory/*/lineage", (r) => {
    const row = rows.find((t) =>
      r
        .request()
        .url()
        .includes("/" + t.memory_id + "/"),
    );
    return r.fulfill({
      json: {
        chain_id: "local",
        sources: [],
        derivatives: [],
        signers: [],
        record: {
          id: row.memory_id,
          domain: row.domain_tag,
          author: row.submitting_agent,
          status: "committed",
          content: row.content,
          content_hash: "a".repeat(64),
        },
      },
    });
  });
  const btn = (name) => page.getByRole("button", { name, exact: true });
  await btn("Task board").click();
  const board = page.locator(".mx-task-board");
  await board.getByLabel("Domain").selectOption({ label: "Design" });
  await btn("Done · 2").click();
  return { send, rows, btn, board };
}
for (const mode of ["verified", "stale", "lost", "denied", "unchanged"]) {
  test("reviewed slot order: " + mode, async ({ page }) => {
    const { send, rows, btn, board } = await filteredBoard(page);
    const writes = [];
    await page.route("**/tasks/order", (r) => {
      const data = r.request().postDataJSON();
      writes.push(data);
      if (mode === "lost") return r.abort();
      if (mode === "denied") return r.fulfill({ status: 403 });
      if (mode === "verified") [rows[0], rows[2]] = [rows[2], rows[0]];
      return r.fulfill({
        json: { task_status: "done", task_ids: data.slot_ids },
      });
    });
    await btn("Arrange 2 visible tasks").click();
    await expect(btn("Save order")).toBeDisabled();
    const down = page.getByRole("button", { name: /Move down:.*first/ });
    await down.focus();
    await page.keyboard.press("Enter");
    const order = page.locator(".mx-order");
    await expect(order.locator("li").last()).toBeFocused();
    await expect(order.locator("li").first()).toContainText("last");
    if (mode === "stale") {
      rows[0].task_status = "planned";
      await send("task");
      await expect(order).toContainText("Board changed");
      await expect(order.locator("li")).toHaveCount(0);
      await expect(btn("Cancel")).toBeFocused();
      await expect(btn("Save order")).toBeDisabled();
      await btn("Cancel").click();
      expect(writes).toEqual([]);
      return;
    }
    await btn("Save order").click();
    await expect(board).toContainText(
      mode === "verified"
        ? "Order saved and verified"
        : mode === "denied"
          ? "Access denied"
          : "Order not confirmed",
    );
    expect(writes).toEqual([
      {
        task_status: "done",
        expected_ids: ["first", "last"],
        slot_ids: ["last", "first"],
      },
    ]);
    await expect(board.locator("article").first()).toContainText(
      mode === "verified" ? "last" : "first",
    );
  });
}
for (const mode of ["pending", "reopened", "cancel", "partial", "mismatch"]) {
  test("reviewed board clear: " + mode, async ({ page }) => {
    const { rows, board, btn, send } = await filteredBoard(page);
    const writes = [];
    await page.route("**/memory/*/forget", (r) => {
      writes.push([
        r.request().url().split("/").at(-2),
        r.request().postDataJSON(),
      ]);
      if (mode === "partial")
        return writes.length === 1
          ? r.fulfill({ json: { memory_id: "first", status: "deprecated" } })
          : r.fulfill({ status: 412 });
      if (mode === "mismatch")
        return r.fulfill({
          json: { memory_id: "hidden", status: "deprecated" },
        });
      return r.fulfill({
        status: 202,
        json: { memory_id: "first", status: "confirmation_pending" },
      });
    });
    await btn("Review clear · 2").click();
    const submit = btn("Submit 2 forget requests");
    await expect(submit).toBeVisible();
    await expect(board.locator(".mx-forget")).not.toContainText("hidden");
    if (mode === "reopened" || mode === "cancel") {
      if (mode === "reopened") {
        rows[0].task_status = "planned";
        await send("task");
        await expect(board.locator(".mx-forget")).toContainText(
          "Nothing was sent",
        );
        await expect(submit).toHaveCount(0);
      }
      await btn("Cancel").click();
      await expect(board).toBeVisible();
      expect(writes).toEqual([]);
      return;
    }
    await submit.click();
    await expect(board).toHaveCount(0);
    const receipt = page.locator(".mx-receipt");
    await expect(receipt).toContainText(
      mode === "partial" ? "1 of 2 confirmed deprecated" : "1 skipped",
    );
    if (mode === "mismatch")
      await expect(receipt).toContainText("Outcome unknown");
    if (mode === "pending")
      await expect(receipt).toContainText("Confirmation pending");
    expect(writes).toEqual(
      (mode === "partial" ? ["first", "last"] : ["first"]).map((id) => [
        id,
        {
          chain_id: "local",
          content_hash: "a".repeat(64),
          terminal_status: "done",
        },
      ]),
    );
  });
}
for (const mode of [
  "verified",
  "handoff",
  "withdrawn",
  "older receipt",
  "cancel",
  "conflict",
  "lost",
  "denied",
  "mismatch",
  "stop",
  "access",
]) {
  test("active column drop: " + mode, async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 800 });
    const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
    const rows = ["one", "hidden", "two"].map((memory_id, i) => ({
      ...boardTask,
      memory_id,
      content: "Same title",
      domain_tag: i === 1 ? "Private" : "Design",
      task_status: "in_progress",
      task_picked_up_by: "Birch",
      drop_review: String(i).repeat(64),
      changes: [
        {
          sequence: mode === "older receipt" ? "9" : "5",
          operation: "pickup",
          actor: "Birch",
          version: 1,
          prior_status: "in_progress",
          next_status: "in_progress",
          prior_assignee: "Birch",
          next_assignee: "Birch",
          prior_pickup: "",
          next_pickup: "Birch",
          recorded_at: new Date().toISOString(),
        },
      ],
    }));
    const writes = [];
    let pending;
    await page.route("**/dashboard/tasks?all=true&limit=500", (r) =>
      r.fulfill({ json: { tasks: rows, total: rows.length } }),
    );
    const find = (r) =>
      rows.find((t) =>
        r
          .request()
          .url()
          .includes("/" + t.memory_id + "/"),
      );
    await page.route("**/tasks/*/ownership*", (r) =>
      r.fulfill({ json: find(r) }),
    );
    await page.route("**/tasks/*/drop", (r) => {
      const t = find(r);
      writes.push([t.memory_id, r.request().postDataJSON()]);
      if (mode === "denied") return r.fulfill({ status: 403 });
      if (mode === "conflict") return r.fulfill({ status: 409 });
      if (mode === "lost") return r.abort();
      t.task_status = "dropped";
      t.task_status_updated_at = new Date().toISOString();
      t.changes = [
        {
          sequence: "8",
          operation: "board_status",
          version: 2,
          prior_status: "in_progress",
          next_status: "dropped",
          prior_assignee: "Birch",
          next_assignee: "Birch",
          prior_pickup: "Birch",
          next_pickup: "Birch",
          recorded_at: new Date().toISOString(),
        },
      ];
      const reply = () =>
        r.fulfill({
          json: {
            memory_id: t.memory_id,
            task_status: "dropped",
            sequence: mode === "mismatch" ? "7" : "8",
          },
        });
      if (mode === "stop" || mode === "access") {
        pending = reply;
        return;
      }
      return reply();
    });
    const btn = (name) => page.getByRole("button", { name, exact: true });
    await btn("Task board").click();
    const board = page.locator(".mx-task-board");
    await board.getByLabel("Domain").selectOption({ label: "Design" });
    await btn("In progress · 2").click();
    await btn("Review move to Dropped · 2").click();
    const review = board.locator(".mx-drop"),
      submit = btn("Move 2 tasks to Dropped");
    await expect(submit).toBeVisible();
    await expect(review).toContainText("Picked up by Birch");
    await expect(review).not.toContainText("hidden");
    expect(
      await review.evaluate((el) => el.scrollWidth <= el.clientWidth),
    ).toBe(true);
    if (["cancel", "handoff", "withdrawn"].includes(mode)) {
      if (mode !== "cancel") {
        if (mode === "withdrawn") rows.pop();
        else rows[2].assignee = "Cedar";
        await send("task");
        await expect(review.getByRole("alert")).toContainText(
          "Nothing was sent",
        );
        await expect(submit).toHaveCount(0);
      }
      await page.keyboard.press("Escape");
      await expect(review).toHaveCount(0);
      expect(writes).toEqual([]);
      return;
    }
    await submit.evaluate((el) => {
      el.click();
      el.click();
    });
    if (mode === "stop" || mode === "access") {
      await expect.poll(() => !!pending).toBe(true);
      if (mode === "access") {
        await send("access");
        await expect(board).toHaveCount(0);
        await pending();
        await expect(page.locator("body")).not.toContainText("Same title");
        expect(writes).toHaveLength(1);
        return;
      }
      await btn("Stop after current").click();
      await pending();
    }
    await expect(btn("Back to board")).toBeVisible();
    await expect(review).toContainText(
      {
        verified: "2 of 2 verified",
        stop: "1 of 2 verified",
        denied: "access unavailable",
        conflict: "Task changed",
        "older receipt": "Not confirmed",
        lost: "Not confirmed",
        mismatch: "Not confirmed",
      }[mode],
    );
    if (mode !== "verified") await expect(review).toContainText("Skipped");
    expect(writes).toEqual(
      (mode === "verified" ? [0, 2] : [0]).map((i) => [
        rows[i].memory_id,
        { drop_review: rows[i].drop_review },
      ]),
    );
    await btn("Back to board").click();
    if (mode === "verified") {
      await expect(btn("In progress · 0")).toBeFocused();
      await expect(btn("Dropped · 2")).toBeVisible();
    }
    await expect(board.getByLabel("Domain")).toHaveValue("=Design");
  });
}
for (const mode of [
  "verified",
  "pending",
  "reassigned",
  "before",
  "picked up",
  "denied",
  "lost",
  "conflict",
  "keep both",
  "access",
  "wrong link",
]) {
  test("planned replacement: " + mode, async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 820 });
    const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
    const original = {
      ...boardTask,
      task_status: "planned",
      task_picked_up_by: "",
      drop_review: "a".repeat(64),
      changes: [],
    };
    const replacement = {
      ...original,
      memory_id: "b27fda6a-b651-4d68-9f0a-c989179aa41d",
      submitting_agent: "Robin",
      assignee: "",
      content: "[TASK] Revised",
      drop_review: "b".repeat(64),
    };
    const rows = [original, { ...original, memory_id: "duplicate" }];
    const creates = [],
      retirements = [];
    let waiting = mode === "pending";
    await page.route("**/dashboard/tasks?all=true&limit=500", (r) =>
      r.fulfill({ json: { tasks: rows, total: rows.length } }),
    );
    await page.route("**/tasks/*/ownership*", (r) => {
      const id = r.request().url().split("/").at(-2);
      if (id === replacement.memory_id && waiting)
        return r.fulfill({ status: 404 });
      const task = rows.find((t) => t.memory_id === id);
      return task ? r.fulfill({ json: task }) : r.fulfill({ status: 404 });
    });
    await page.route("**/dashboard/tasks", (r) => {
      creates.push(r.request().postDataJSON());
      if (mode === "denied") return r.fulfill({ status: 403 });
      rows.push(replacement);
      if (mode === "reassigned") original.drop_review = "c".repeat(64);
      if (mode === "picked up") replacement.task_status = "in_progress";
      return r.fulfill({
        status: 201,
        json: {
          memory_id: replacement.memory_id,
          task_status: "planned",
          domain: "Design",
          submitting_agent: "Robin",
        },
      });
    });
    await page.route("**/tasks/*/replace", (r) => {
      retirements.push([
        r.request().url().split("/").at(-2),
        r.request().postDataJSON(),
      ]);
      if (mode === "lost") return r.abort();
      if (mode === "conflict") return r.fulfill({ status: 409 });
      const recorded_at = new Date().toISOString();
      original.task_status = "dropped";
      original.task_status_updated_at = recorded_at;
      original.changes = [
        {
          operation: "board_status",
          recorded_at,
          sequence: "18",
          prior_status: "planned",
          next_status: "dropped",
          prior_assignee: "Birch",
          next_assignee: "Birch",
          prior_pickup: "",
          next_pickup: "",
          version: 2,
        },
      ];
      original.replacements = replacement.replacements = [
        {
          sequence: "18",
          recorded_at,
          original_id: taskId,
          replacement_id:
            mode === "wrong link" ? "duplicate" : replacement.memory_id,
        },
      ];
      return r.fulfill({
        json: {
          memory_id: taskId,
          task_status: "dropped",
          sequence: "18",
          replacement_id: replacement.memory_id,
        },
      });
    });
    const board = page.locator(".mx-task-board"),
      modal = board.locator(".mx-edit-task");
    const btn = (name) => modal.getByRole("button", { name, exact: true });
    await page.getByRole("button", { name: "Task board", exact: true }).click();
    await board.getByRole("searchbox").fill("Atlas");
    const edit = board
      .locator("article")
      .filter({ hasText: taskId })
      .getByText("Edit task");
    await edit.focus();
    await page.keyboard.press("Enter");
    const field = modal.getByLabel("New description");
    await expect(field).toBeFocused();
    await expect(field).toHaveValue("Review Atlas");
    await expect(btn("Review replacement")).toBeDisabled();
    await field.fill("Revised");
    await btn("Review replacement").click();
    await expect(modal).toContainText("Assigned to Birch");
    await expect(modal).toContainText(taskId);
    expect(await modal.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
      true,
    );
    if (mode === "before" || mode === "access") {
      if (mode === "access") {
        await send("access");
        await expect(modal).toHaveCount(0);
      } else {
        original.assignee = "Other";
        await send("task");
        await expect(modal).toContainText("Nothing was submitted");
      }
      expect(creates).toHaveLength(0);
      return;
    }
    await btn("Create replacement").evaluate((el) => {
      el.click();
      el.click();
    });
    if (mode === "denied") {
      await expect(modal).toContainText("Access unavailable");
      await expect(modal).not.toContainText(taskId);
      expect(retirements).toHaveLength(0);
      return;
    }
    await expect(modal).toContainText(replacement.memory_id);
    if (waiting) {
      await expect(btn("Retire original")).toHaveCount(0);
      waiting = false;
      await btn("Check again").click();
    }
    if (["picked up", "reassigned"].includes(mode)) {
      await expect(modal).toContainText("Replacement saved separately");
      expect(retirements).toHaveLength(0);
      return;
    }
    await expect(btn("Retire original")).toBeVisible();
    expect(creates).toEqual([{ domain: "Design", content: "Revised" }]);
    expect(retirements).toHaveLength(0);
    if (mode === "keep both") {
      await page.keyboard.press("Escape");
      await expect(modal).toHaveCount(0);
      expect(retirements).toHaveLength(0);
      return;
    }
    await btn("Retire original").evaluate((el) => {
      el.click();
      el.click();
    });
    await expect(modal.getByRole("heading")).toHaveText(
      ["lost", "wrong link"].includes(mode)
        ? "Retirement unconfirmed"
        : mode === "conflict"
          ? "Replacement saved separately"
          : "Task replaced",
    );
    expect(retirements).toEqual([
      [
        taskId,
        {
          drop_review: "a".repeat(64),
          replacement_id: replacement.memory_id,
          replacement_review: "b".repeat(64),
        },
      ],
    ]);
    await btn("Close").click();
    await expect(board.getByRole("searchbox")).toBeFocused();
    await expect(board.getByRole("searchbox")).toHaveValue("Atlas");
    if (mode === "verified") {
      const history = board.locator("dialog");
      await board.locator("article").filter({ hasText: taskId }).getByText("View ownership").click();
      await history.getByText("Compare with replacement").press("Enter");
      const before = history.getByRole("region", { name: "Task comparison" });
      await expect(before).toContainText("Original · Viewing");
      await expect(before).toContainText("Revised");
      await page.keyboard.press("Escape");
      await expect(history).toHaveCount(0);
      await board.getByRole("searchbox").fill("Revised");
      await board.getByText("View ownership").click();
      await expect(history).toContainText("Replaces " + taskId);
      const compare = history.getByRole("button", { name: "Compare with original" });
      const panel = history.getByRole("region", { name: "Task comparison" });
      original.replacements = [{ ...replacement.replacements[0], sequence: "19" }];
      await compare.press("Enter");
      await expect(history.getByRole("alert")).toContainText("couldn’t verify both tasks");
      await expect(history).not.toContainText("Review Atlas");
      await history.getByText("Hide comparison").press("Enter");
      original.replacements = replacement.replacements;
      await compare.press("Enter");
      await expect(panel).toContainText("Review Atlas");
      await expect(panel).toContainText("Dropped · Attributed to Birch");
      await expect(panel).toContainText("Filed by Robin");
      await expect(panel).toContainText("Planned · Unassigned");
      expect(await history.evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
      await send("access");
      await expect(panel).toHaveCount(0);
      await expect(board.locator("dialog")).toHaveCount(0);
      expect(creates).toHaveLength(1);
      expect(retirements).toHaveLength(1);
    }
  });
}
test("ownership follows edits beyond the board and rechecks earlier links during message review", async ({ page }) => {
  await liveShell(page, r => r.fulfill({ json: graph }));
  const ids = ["original-task-0001", "middle-task-000002", "latest-task-000003"];
  const links = ids.slice(1).map((id, i) => ({
    original_id: ids[i], replacement_id: id, sequence: String(i + 1),
    recorded_at: "2026-01-01T03:00:00Z",
  }));
  const cards = ids.map((id, i) => ({
    ...boardTask, memory_id: id, content: "[TASK] " + ["Sketch", "Prototype", "Review"][i],
    task_status: i === 2 ? "planned" : "dropped", assignee: ["Birch", "Mira", "Lin"][i],
    replacements: links.filter(link => [link.original_id, link.replacement_id].includes(id)),
  }));
  await page.route("**/dashboard/tasks?all=true&limit=500", r =>
    r.fulfill({ json: { tasks: [cards[2]], total: 1 } }));
  await page.route("**/tasks/*/ownership*", r => {
    const id = new URL(r.request().url()).pathname.split("/").at(-2);
    return r.fulfill({ json: cards[ids.indexOf(id)] });
  });
  await page.route("**/dashboard/pipeline?**", r => r.fulfill({ json: {
    items: ids.map((id, i) => ({ pipe_id: "message-" + i, from_agent: "Birch",
      to_agent: "Mira", payload: "Discussion of " + id, status: "pending" })),
    has_more: false,
  } }));
  await page.getByRole("button", { name: "Task board", exact: true }).click();
  const board = page.locator(".mx-task-board");
  await board.getByText("View ownership").click();
  const dialog = board.locator(".mx-evidence");
  const press = name => dialog.getByRole("button", { name, exact: true }).press("Enter");
  for (const owner of ["Mira", "Birch"]) {
    await press("Compare with original");
    await press("Inspect original ownership");
    await expect(dialog.locator("dd").nth(1)).toHaveText(owner);
    await expect(dialog.getByText("Open board card")).toHaveCount(0);
  }
  await press("Compare with replacement");
  await expect(dialog).toContainText("Already in this review");
  await press("Search task references");
  await expect(dialog.locator("details")).toHaveCount(1);
  await expect(dialog.locator("details")).toContainText("Discussion of " + ids[0]);
  // The edit is withdrawn after the initial path check but before the
  // response to the message search. Never render the newly arrived text.
  await page.route("**/dashboard/pipeline?**", r => {
    cards[2].replacements = [];
    return r.fallback();
  }, { times: 1 });
  await press("Refresh records");
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText("Sketch");
  await expect(dialog).not.toContainText("Discussion of");
  await press("Back to ownership");
  await expect(dialog.getByRole("alert")).toBeVisible();
  cards[2].replacements = [links[1]];
  await press("Back to previous task");
  await expect(dialog.getByText("Compare with original")).toBeFocused();
  await expect(dialog).toContainText("Prototype");
  await press("Back to previous task");
  await expect(dialog.getByText("Compare with original")).toBeFocused();
  await expect(dialog).toContainText("Assigned to");
});

async function handoffCard(page, respond, preview = { access: "read_write" }) {
  await page.setViewportSize({ width: 390, height: 820 });
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  const row = {
    ...boardTask,
    task_status: "in_progress",
    task_picked_up_by: "Birch",
    changes: [],
    assignment_review: "a".repeat(64),
  };
  const agents = ["Birch", "c".repeat(64), "c".repeat(63) + "d"].map(
    (agent_id) => ({ agent_id, name: "Reviewer", provider: "Local" }),
  );
  await page.route("**/dashboard/tasks?all=true&limit=500", (r) =>
    r.fulfill({ json: { tasks: [row], total: 1 } }),
  );
  await page.route("**/tasks/*/ownership*", (r) => r.fulfill({ json: row }));
  await page.route("**/pipeline/recipients", (r) =>
    r.fulfill({ json: { agents } }),
  );
  await page.route("**/tasks/*/handoff-preview", (r) =>
    r.fulfill({ json: preview }),
  );
  await page.route("**/tasks/*/handoff", respond);
  await page.getByRole("button", { name: "Task board", exact: true }).click();
  const board = page.locator(".mx-task-board");
  await board.getByText("View ownership").click();
  await board.getByText("Open board card").click();
  const trigger = board.getByText("Change assignment");
  await trigger.click();
  const review = board.locator(".mx-handoff");
  await review.locator("select").selectOption(agents[2].agent_id);
  await review.getByText("Review assignment", { exact: true }).click();
  return { review, trigger, send, agents, row };
}

for (const [access, message] of [
  ["no_read", "cannot read"],
  ["unexpected", "Couldn’t verify"],
]) {
  test("handoff blocks submission on " + access, async ({ page }) => {
    const { review } = await handoffCard(page, (r) => r.abort(), { access });
    await expect(review.getByRole("alert")).toContainText(message);
    await expect(review.getByText("Hand off task")).toHaveCount(0);
    await review.getByText("Edit", { exact: true }).click();
    await expect(review.getByRole("combobox")).toBeVisible();
  });
}
test("reviewed handoff distinguishes duplicate names, restores focus and handles conflict", async ({
  page,
}) => {
  const writes = [];
  const { review, trigger, agents, row } = await handoffCard(page, (r) => {
    writes.push(r.request().postDataJSON());
    return r.fulfill({ status: 409 });
  });
  await expect(review).toContainText(agents[2].agent_id);
  await expect(review).toContainText("Picked up by Birch");
  expect(await review.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
  expect(writes).toHaveLength(0);
  await trigger.click();
  await review.getByText("Review unassignment").click();
  await expect(review).toContainText("No new notice");
  await review.getByText("Unassign task").click();
  await expect(review.getByRole("alert")).toContainText("changed");
  expect(writes).toEqual([
    { assignee: "", assignment_review: row.assignment_review },
  ]);
});
test("reviewed handoff compares the refreshed card after a conflict without repeating the write", async ({
  page,
}) => {
  let writes = 0;
  const { review, agents, row, send } = await handoffCard(page, (r) => {
    writes++;
    row.assignee = agents[1].agent_id;
    row.task_picked_up_by = "";
    row.participant_names = { [row.assignee]: "Reviewer" };
    row.assignment_review = "b".repeat(64);
    return r.fulfill({ status: 409 });
  });
  await review.getByText("Hand off task").click();
  const diff = review.getByRole("region", { name: "What changed" });
  await expect(diff).toContainText("Before: Assigned to Birch");
  await expect(diff).toContainText(
    "Now: Assigned to Reviewer · " + agents[1].agent_id,
  );
  await expect(diff).not.toContainText(agents[2].agent_id);
  await expect(diff).toContainText("Now: None recorded");
  await expect(review.getByText("Hand off task")).toHaveCount(0);
  expect(await review.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await send("access");
  await expect(review).toHaveCount(0);
  expect(writes).toBe(1);
});

test("reviewed handoff never retries a lost receipt and removes evidence on withdrawal", async ({
  page,
}) => {
  const writes = [];
  const { review, send, agents, row } = await handoffCard(page, (r) => {
    writes.push(r.request().postDataJSON());
    return r.abort();
  });
  await review.getByText("Hand off task").click();
  await expect(review.getByRole("alert")).toContainText("unconfirmed");
  await expect(review.getByText("Hand off task")).toHaveCount(0);
  expect(writes).toEqual([
    {
      assignee: agents[2].agent_id,
      reviewed_recipient: agents[2],
      reviewed_access: "read_write",
      assignment_review: row.assignment_review,
    },
  ]);
  await send("access");
  await expect(review).toHaveCount(0);
});

for (const notice of [true, false]) {
  test(
    "reviewed handoff checks the notice after immediate pickup: " + notice,
    async ({ page }) => {
      const { review, row } = await handoffCard(page, (r) => {
        const { assignee } = r.request().postDataJSON();
        const entry = {
          sequence: "20",
          version: 5,
          operation: "assignment",
          prior_assignee: row.assignee,
          next_assignee: assignee,
          prior_status: "in_progress",
          next_status: "in_progress",
          prior_pickup: "Birch",
          next_pickup: "",
          recorded_at: new Date().toISOString(),
        };
        row.assignee = assignee;
        row.task_picked_up_by = assignee;
        row.assignment_review = "b".repeat(64);
        row.changes = [
          {
            ...entry,
            sequence: "21",
            operation: "pickup",
            actor: assignee,
            prior_pickup: "",
            next_pickup: assignee,
            prior_assignee: assignee,
          },
          entry,
        ];
        row.notices = [{ version: notice ? 5 : 4, agent: assignee }];
        return r.fulfill({
          json: {
            memory_id: row.memory_id,
            assignee,
            sequence: "20",
            assignment_version: 5,
            notification_created: true,
            changed: true,
            task_status: "in_progress",
          },
        });
      });
      await review.getByText("Hand off task").click();
      await expect(review).toContainText(
        notice ? "Inbox notice verified" : "Assignment unconfirmed",
      );
    },
  );
}

for (const mode of ["stale", "conflict", "wrong receipt", "lost", "access"]) {
  test("reviewed status: " + mode, async ({ page }) => {
    const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
    const row = {
      ...boardTask,
      task_status: "in_progress",
      task_picked_up_by: "Birch",
      status_review: "a".repeat(64),
      changes: [],
    };
    await page.route("**/dashboard/tasks?all=true&limit=500", (r) =>
      r.fulfill({ json: { tasks: [row], total: 1 } }),
    );
    await page.route("**/tasks/*/ownership*", (r) => r.fulfill({ json: row }));
    let writes = 0;
    await page.route("**/tasks/*/transition", (r) => {
      writes++;
      if (mode === "lost") return r.abort();
      if (mode === "wrong receipt") {
        row.task_status = "done";
        return r.fulfill({
          json: { memory_id: taskId, task_status: "done", sequence: "9" },
        });
      }
      return r.fulfill({ status: 409 });
    });
    await page.getByRole("button", { name: "Task board", exact: true }).click();
    const board = page.locator(".mx-task-board");
    await board.getByText("View ownership").click();
    await board.getByText("Open board card").click();
    const trigger = board.getByText("Change status");
    await trigger.click();
    const review = board.locator(".mx-transition");
    await review.getByLabel("New status").selectOption("done");
    await expect(review).toContainText("Last pickup: Birch");
    await page.keyboard.press("Escape");
    await expect(trigger).toBeFocused();
    expect(writes).toBe(0);
    await trigger.click();
    await review.getByLabel("New status").selectOption("done");
    if (mode === "access") {
      await send("access");
      await expect(review).toHaveCount(0);
      expect(writes).toBe(0);
      return;
    }
    if (mode === "stale") {
      row.status_review = "c".repeat(64);
      row.task_status = "dropped";
      await send("task");
    } else await review.getByText("Mark as Done").click();
    await expect(review.getByRole("alert")).toContainText(
      ["stale", "conflict"].includes(mode) ? "changed" : "unconfirmed",
    );
    await expect(review.getByText("Mark as Done")).toHaveCount(0);
    if (mode === "stale") {
      const diff = review.getByRole("region", { name: "What changed" });
      await expect(diff).toContainText("Before: In progress");
      await expect(diff).toContainText("Now: Dropped");
      await expect(diff).toContainText("Attribution alone");
    }
    expect(writes).toBe(mode === "stale" ? 0 : 1);
  });
}

test("narrow inspector returns to the exact memory deep in a long rewound list", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await open(page, denseScene(250));
  await openTimeline(page);
  const timeline = page.getByRole("slider", { name: "Creation time" });
  await timeline.fill("199");
  const rows = page.locator(".mx-list button");
  const row = rows.last();
  await rows.first().focus();
  await page.keyboard.press("End");
  await expect(row).toBeFocused();
  await expect(row).toHaveAttribute("aria-pressed", "false");
  await page.keyboard.press("ArrowUp");
  await expect(rows.nth(198)).toBeFocused();
  await page.keyboard.press("ArrowDown");
  await expect(row).toBeFocused();
  await page.keyboard.press("Enter");
  const panel = page.getByRole("complementary", { name: "Memory details" });
  await expect(panel).toBeFocused();
  await expect(panel.locator("blockquote")).toHaveText("Finding 0");
  await expect(panel.locator("blockquote")).toBeInViewport();
  const reveal = panel.getByRole("button", { name: "Show in list" });
  await reveal.press("Enter");
  await expect(row).toBeFocused();
  await expect(row).toBeInViewport();
  await expect(row).toHaveAttribute("aria-pressed", "true");
  await expect(timeline).toHaveValue("199");
  await row.press("Enter");
  await expect(panel).toBeFocused();
  await page.setViewportSize({ width: 1180, height: 768 });
  await expect(reveal).toBeHidden();
  await row.click();
  await expect(row).toBeFocused();
  await page.keyboard.press("Home");
  await expect(rows.first()).toBeFocused();
  await expect(row).toHaveAttribute("aria-pressed", "true");
});

test("narrow inspector keyboard round trip preserves the selected time and hides current actions", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await liveShell(page, (r) => r.fulfill({ json: graph }));
  const explorer = page.locator(".memory-explorer");
  const jump = explorer.getByRole("button", { name: "Inspect selection" });
  const details = explorer.getByRole("complementary", {
    name: "Memory details",
  });
  await openTimeline(explorer);
  const timeline = explorer.getByRole("slider", { name: "Creation time" });
  const map = explorer.getByRole("region", { name: "Memory map and timeline" });
  await timeline.fill("1");
  await jump.focus();
  await page.keyboard.press("Enter");
  await expect(details).toBeFocused();
  await expect(details.locator("blockquote")).toHaveText("Independent review");
  await expect(
    details.getByRole("group", { name: "Manage memory" }),
  ).toHaveCount(0);
  await expect(details.getByText("View source trail")).toHaveCount(0);
  await page.keyboard.press("Tab");
  await expect(details.getByText("Back to map")).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(map).toBeFocused();
  await expect(timeline).toHaveValue("1");
  await explorer.getByText("Latest", { exact: true }).click();
  await jump.click();
  await expect(
    details
      .getByRole("group", { name: "Manage memory" })
      .getByText("Edit tags"),
  ).toBeVisible();
  await expect(
    details
      .getByRole("group", { name: "Inspect evidence" })
      .getByText("View source trail"),
  ).toBeVisible();
  for (const width of [320, 390, 768, 1024, 1280]) {
    await page.setViewportSize({ width, height: 800 });
    expect(
      await explorer.evaluate((el) => el.scrollWidth <= el.clientWidth),
    ).toBe(true);
  }
  await expect(jump).not.toBeVisible();
});
async function healthPanel(page) {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  const data = {
    health: {
      sage: "running",
      version: "12.0.0",
      uptime: "2h20m14s",
      chain: {
        chain_id: "local-review",
        moniker: "Test Mac",
        block_height: "543",
        block_time: "2025-01-01T00:00:00Z",
        catching_up: false,
        mempool_txs: "0",
        peers: "0",
        app_version: "26",
        app_hash: "1234567890abcdef",
      },
      embedder: {
        provider: "hash",
        online: true,
        reranker: { enabled: false },
      },
    },
    stats: { total_memories: 72, projection: { partial: true } },
    "network/agents": {
      agents: [
        {
          name: "Atlas",
          agent_id: "atlas",
          last_seen: new Date().toISOString(),
          memory_count: 42,
        },
        { name: "Birch", agent_id: "birch" },
      ],
    },
    "chain/validators": {
      count: 1,
      block_height: "544",
      total_voting_power: "9007199254740997",
      validators: [
        { agent_id: "a".repeat(64), voting_power: "9007199254740997" },
      ],
    },
    "federation/connections": {
      connections: [
        {
          remote_chain_id: "peer",
          peer_name: "Studio",
          status: "active",
          expired: true,
        },
      ],
    },
  };
  for (const key of Object.keys(data))
    await page.route("**/dashboard/" + key, (r) => {
      const payload = data[key];
      if (typeof payload === "function") return payload(r);
      return typeof payload === "number"
        ? r.fulfill({ status: payload })
        : r.fulfill({ json: payload });
    });
  const trigger = page.getByRole("button", {
    name: "Node health",
    exact: true,
  });
  const panel = page.locator("dialog.mx-health");
  const refresh = () => panel.getByRole("button", { name: "Refresh now" }).click();
  return { trigger, panel, data, refresh, send };
}

test("executed validator proposals compare only exact height pairs and discard unavailable history", async ({ page }) => {
  await page.setViewportSize({ width: 350, height: 780 });
  const { panel, send } = await healthPanel(page);
  const id = "f".repeat(32);
  let operation = "domain_reassign";
  await page.route("**/dashboard/governance/proposals/" + id, r => r.fulfill({ json: {
    proposal: { proposal_id: id, operation, status: "executed", executed_height: 500 },
  } }));
  let mode = "ok";
  const row = (key, power) => ({ agent_id: key.repeat(64), voting_power: power });
  await page.route("**/dashboard/chain/validators?height=*", r => {
    const height = new URL(r.request().url()).searchParams.get("height");
    const before = height === "501";
    if (mode === "denied" && before) return r.fulfill({ status: 403 });
    return r.fulfill({ json: {
      block_height: mode === "stale" ? "544" : height,
      count: 3, total_voting_power: before ? "23" : "24",
      validators: [row("a", "10"), row("b", before ? "6" : "7"), row(before ? "c" : "d", "7")],
    } });
  });
  await page.evaluate(id => {
    window.feed.onopen();
    window.feed.dispatchEvent(new MessageEvent("governance", {
      data: JSON.stringify({ data: { action: "propose", proposal_id: id } }),
    }));
  }, id);
  await page.locator(".mx-live-toggle").press("Enter");
  await page.getByText("Check proposal status").press("Enter");
  await expect(page.getByText("Transfer domain ownership")).toBeVisible();
  const check = page.getByRole("button", { name: "Check voting power · #502" });
  await expect(check).toHaveCount(0);
  operation = "update_power";
  await page.getByText("Refresh status").click();
  await check.press("Enter");
  await expect(panel).toContainText("Voting power may have changed again");
  const compare = panel.getByRole("button", { name: "Compare voting power · #501 and #502" });
  await compare.press("Enter");
  await panel.getByText("Inspect changes").press("Enter");
  const changes = panel.locator(".nh-changes");
  await expect(changes.locator("li")).toHaveCount(3);
  await expect(changes).toContainText("Voting power · 6 → 7");
  await expect(changes).toContainText("Removed · 7 → Not listed");
  await expect(changes).toContainText("Added · Not listed → 7");
  await expect(changes).not.toContainText("a".repeat(64));
  await changes.getByLabel("Find a changed validator by ID").fill("c".repeat(64));
  await expect(changes.locator("li")).toHaveCount(1);
  await expect(changes).toContainText("Removed · 7 → Not listed");
  expect(await panel.evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
  for (mode of ["stale", "denied"]) {
    await compare.press("Enter");
    await expect(changes).toContainText("Couldn’t verify both lists");
    await expect(changes.locator("li")).toHaveCount(0);
  }
  await send("access");
  await expect(panel).toHaveCount(0);
});

test("live validator change compares the scheduled height with fresh voting power", async ({ page }) => {
  await page.setViewportSize({ width: 350, height: 780 });
  const { panel, data, refresh, send } = await healthPanel(page);
  const notify = () => page.evaluate(() => {
    window.feed.dispatchEvent(new MessageEvent("block", {
      data: JSON.stringify({ data: { height: "543", transactions: 0, validator_update: true,
        block_hash: "AB".repeat(32), block_time: "2026-01-01T00:00:00Z" } }),
    }));
  });
  await page.evaluate(() => window.feed.onopen());
  await notify();
  await page.locator(".mx-live-toggle").press("Enter");
  const check = page.getByRole("button", { name: "Check voting power · #545" });
  await check.press("Enter");
  await expect(panel).toContainText("Validator change scheduled for #545");
  await expect(panel).toContainText("before the scheduled change");
  data["chain/validators"].block_height = "545";
  await refresh();
  await expect(panel).toContainText("This list covers the scheduled block");
  data["chain/validators"].block_height = "546";
  await refresh();
  await expect(panel).toContainText("Voting power may have changed again");
  data["chain/validators"] = 403;
  await refresh();
  await expect(panel.locator("p[role=status]").first()).toContainText("Access denied");
  await expect(panel).not.toContainText("9007199254740997");
  await page.keyboard.press("Escape");
  await expect(check).toBeFocused();

  await check.press("Enter");
  await expect(panel).toBeVisible();
  await send(...Array(101).fill("recall"));
  await expect(page.locator(".mx-live-body li")).toHaveCount(100);
  await expect(page.locator(".mx-live-body")).not.toContainText("Check voting power");
  await page.keyboard.press("Escape");
  await expect(page.locator(".mx-live-toggle")).toBeFocused();

  await notify();
  await check.press("Enter");
  await expect(panel).toBeVisible();
  await send("access");
  await expect(panel).toHaveCount(0);
  await expect(page.locator(".mx-live-body")).not.toContainText("Check voting power");
  await expect(page.locator(".mx-live-toggle")).toBeFocused();
});

test("node health keeps the map date, distinguishes idle from pending and handles disabled federation", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const { trigger, panel, data, refresh } = await healthPanel(page);
  await openTimeline(page);
  const timeline = page.getByRole("slider", { name: "Creation time" });
  await timeline.fill("1");
  const menu = page.getByRole("button", { name: "Menu", exact: true });
  await menu.click();
  await trigger.click();
  for (const text of [
    "Node healthy",
    "Idle",
    "Single node",
    "9007199254740997",
    "Atlas",
    "Visible memories · partial",
    "Studio",
    "expired",
    "Keyword only",
  ])
    await expect(panel).toContainText(text);
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  data.health.chain.block_height = "0";
  data.health.chain.block_time = "0001-01-01T00:00:00Z";
  await refresh();
  await expect(panel).toContainText("Partial health data");
  await expect(panel).not.toContainText("Idle");
  data.health.chain.block_height = "543";
  data.health.chain.block_time = "2025-01-01T00:00:00Z";
  data.health.chain.mempool_txs = "1";
  data["federation/connections"] = 501;
  await refresh();
  await expect(panel).toContainText("Waiting for a block");
  await expect(panel).toContainText("Federation is off");
  await expect(panel).not.toContainText("Studio");
  await page.keyboard.press("Escape");
  await expect(menu).toBeFocused();
  await expect(timeline).toHaveValue("1");
  await expect(page.locator("aside blockquote")).toHaveText(
    "Independent review",
  );
});

test("node health checks validator totals and lets operators find a full ID", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 820 });
  const { trigger, panel, data, refresh } = await healthPanel(page);
  const roster = data["chain/validators"];
  for (let i = 1; i <= 20; i++)
    roster.validators.push({
      agent_id: i.toString(16).padStart(64, "0"),
      voting_power: "1",
    });
  roster.count = 21;
  roster.total_voting_power = "9007199254741017";
  await page.getByRole("button", { name: "Menu", exact: true }).click();
  await trigger.click();
  await panel.getByText("Inspect validators").press("Enter");
  const list = panel.locator(".nh-validators");
  await expect(list.locator("li")).toHaveCount(20);
  await expect(panel).toContainText("9007199254741017");
  await expect(panel).toContainText("544");
  await expect(panel).not.toContainText("Single node");
  await list.getByText("Show more validators").press("Enter");
  await expect(list.locator("li")).toHaveCount(21);
  const filter = list.getByRole("searchbox");
  await filter.fill("A".repeat(64));
  await expect(list.locator("code")).toHaveText("a".repeat(64));
  await expect(list).toContainText("Voting power · 9007199254740997");
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await filter.fill("not present");
  await expect(list).toContainText("No matching validators");
  await expect(panel).toContainText("This list is for the next block");
  await panel.getByText("When does voting power change?").click();
  await expect(panel.getByText(/two blocks after/)).toBeVisible();
  roster.block_height = "543";
  await refresh();
  await expect(panel).toContainText("who could vote on the displayed block");
  roster.block_height = "540";
  await refresh();
  await expect(panel).toContainText("readings are out of step");
  roster.total_voting_power = "9007199254741016";
  await refresh();
  await expect(panel).toContainText("Validator check unavailable");
  await expect(list).toHaveCount(0);
  await expect(panel).not.toContainText("9007199254741016");
  await expect(panel).toContainText("Test Mac");
  roster.total_voting_power = "9007199254741017";
  roster.validators[1].agent_id = roster.validators[0].agent_id;
  await refresh();
  await expect(panel).toContainText("Validator check unavailable");
  await expect(list).toHaveCount(0);
});

test("node health removes denied readings, reports validator errors and clears on access changes", async ({
  page,
}) => {
  const { trigger, panel, data, refresh, send } = await healthPanel(page);
  await trigger.click();
  await expect(panel).toContainText("Atlas");
  data["network/agents"] = 403;
  data["chain/validators"] = {
    error: "RPC details",
    count: 0,
    total_voting_power: "0",
  };
  data.stats = 503;
  await refresh();
  await expect(panel).toContainText("Access denied");
  await expect(panel).toContainText("Validator check unavailable");
  await expect(panel).not.toContainText("RPC details");
  await expect(panel).not.toContainText("Atlas");
  await expect(panel).toContainText("Studio");
  data.health = 503;
  await refresh();
  await expect(panel.getByRole("status")).toHaveText("Unavailable");
  await expect(panel).not.toContainText("Test Mac");
  await send("access");
  await expect(panel).toHaveCount(0);
});
test("node health opens existing model setup and returns to fresh readings", async ({
  page,
}) => {
  const { trigger, panel, data } = await healthPanel(page);
  await trigger.click();
  await panel.getByText("Turn on smart memory").click();
  await expect(page.locator("#embedding-setup-title")).toBeVisible();
  data.health.embedder = {
    provider: "ollama",
    online: true,
    model: "example",
    reranker: { enabled: false },
  };
  await expect(page.locator(".wizard-modal:focus")).toBeVisible();
  await page.keyboard.press("Escape");
  await panel.getByText("Set up the reranker").click();
  await expect(page.locator(".wizard-modal:focus")).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(panel).toContainText("example");
  await panel.getByText("Open full Overview").click();
  await expect(page).toHaveURL(/#\/overview$/);
});

test("node health drops overdue identities while other readings update independently", async ({
  page,
}) => {
  const { trigger, panel, data, refresh } = await healthPanel(page);
  await trigger.click();
  await expect(panel).toContainText("Atlas");
  const original = data["network/agents"];
  let delayed;
  data["network/agents"] = (r) => {
    delayed = r;
  };
  data.health.chain.block_height = "589";
  await expect(panel).toContainText("589", { timeout: 6000 });
  await expect(panel).toContainText("Update overdue", { timeout: 6500 });
  await expect(panel).not.toContainText("Atlas");
  await expect(panel).toContainText("Node healthy");
  data["network/agents"] = {
    agents: [{ agent_id: "replacement", name: "New agent" }],
  };
  await refresh();
  await expect(panel).toContainText("New agent");
  await delayed.fulfill({ json: original }).catch(() => {});
  await expect(panel).not.toContainText("Atlas");
  await expect(panel).toContainText("New agent");
});
async function repairView(page, { empty = false } = {}) {
  await libraryShell(page);
  const progress = {
    state: "recovery",
    converted: 7,
    remaining: 0,
    recovery: 2,
    projection_revision: 0,
  };
  const item = {
    memory_id: "a".repeat(64),
    domain: "Design",
    historical_author: "Historical Iris",
    content_preview: "Original decision",
    reason: "author_identity_unresolved",
    assignable: true,
    authority_status: "available",
    authority_owner_id: "Old",
    authority_owned_domain: "Design",
  };
  const inventory = {
    items: [item],
    next_after: item.memory_id,
    agents: [{ name: "Reviewer", agent_id: "b".repeat(64) }],
    assignment_active: true,
    progress,
  };
  const writes = [],
    pages = [];
  let reads = 0;
  await page.route("**/memory/graph?*", (r) => {
    reads++;
    return r.fulfill({ json: empty ? { nodes: [], edges: [] } : graph });
  });
  await page.route("**/memory/adoption-*", (r) => {
    const url = new URL(r.request().url());
    if (url.pathname.endsWith("progress")) return r.fulfill({ json: progress });
    if (url.pathname.endsWith("inventory")) {
      pages.push(url.searchParams.get("after"));
      if (inventory.denied) return r.fulfill({ status: 403 });
      return r.fulfill({
        json: pages.at(-1)
          ? {
              ...inventory,
              items: [
                {
                  ...item,
                  memory_id: "second",
                  assignable: false,
                  content_preview: "Another decision",
                },
              ],
              next_after: "",
            }
          : inventory,
      });
    }
    const body = r.request().postDataJSON();
    writes.push(body);
    if (url.pathname.endsWith("retry"))
      return r.fulfill({
        status: 202,
        json: { status: "retry_requested", ...body },
      });
    if (url.pathname.endsWith("assign")) {
      item.assigned_target = body.target_agent_id;
      return r.fulfill({
        status: 202,
        json: {
          status: "assignment_queued",
          assigned: 1,
          target_agent_id: body.target_agent_id,
        },
      });
    }
    if (url.pathname.endsWith("deprecate")) {
      Object.assign(progress, { state: "complete", recovery: 0 });
      return r.fulfill({
        json: {
          status: "explicitly_deprecated",
          projection_revision: 0,
          deprecated: 2,
          history_preserved: true,
          progress,
        },
      });
    }
    return r.abort();
  });
  await page.goto("http://explorer.test/ui/#/explore");
  const trigger = page.getByRole("button", { name: "Review records" });
  await expect(trigger).toBeVisible();
  return {
    trigger,
    dialog: page.locator(".cerebrum-repair-dialog"),
    progress,
    inventory,
    pages,
    writes,
    reads: () => reads,
  };
}

test("historical repair shows aggregate counts on empty maps and reviews pages only on request", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 820 });
  const { trigger, dialog, pages, writes, reads } = await repairView(page, {
    empty: true,
  });
  await expect(page.locator("aside")).toContainText(
    "No committed memories loaded",
  );
  expect(pages).toEqual([]);
  const before = reads();
  await trigger.click();
  await expect(dialog).toContainText("Historical Iris");
  await dialog.getByText("Load more").click();
  await expect(dialog).toContainText("Another decision");
  expect(pages).toEqual([null, "a".repeat(64)]);
  expect(await dialog.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await dialog.getByRole("checkbox").last().check();
  await expect(
    dialog.getByText("Associate selected", { exact: true }),
  ).toBeDisabled();
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
  await expect.poll(reads).toBeGreaterThan(before);
  expect(writes).toEqual([]);
});
test("historical repair requires an explicit principal and sends only selected IDs", async ({
  page,
}) => {
  const { trigger, dialog, writes } = await repairView(page);
  await trigger.click();
  await dialog.getByRole("checkbox").check();
  const associate = dialog.getByText("Associate selected", { exact: true });
  await expect(associate).toBeDisabled();
  await dialog
    .getByLabel("Associate selected records with")
    .selectOption("b".repeat(64));
  await associate.click();
  await expect(dialog).toContainText("assignment pending");
  expect(writes).toEqual([
    {
      projection_revision: 0,
      expected_count: 2,
      memory_ids: ["a".repeat(64)],
      target_agent_id: "b".repeat(64),
    },
  ]);
});
test("historical repair preserves zero revision and exact typed retirement", async ({
  page,
}) => {
  const { trigger, dialog, writes } = await repairView(page);
  await trigger.click();
  await dialog.getByText("Retry automatic repair").click();
  await expect(dialog).toContainText("queued successfully");
  const confirm = dialog.getByRole("textbox");
  const retire = dialog.getByRole("button", {
    name: "Deprecate all remaining records",
  });
  await confirm.fill("DEPRECATE 1");
  await expect(retire).toBeDisabled();
  await confirm.fill("DEPRECATE 2");
  await retire.click();
  await expect(dialog).toHaveCount(0);
  await expect(page.locator(".mx-repair")).toContainText(
    "No historical records remain",
  );
  expect(writes).toEqual([
    { projection_revision: 0, expected_count: 2 },
    {
      projection_revision: 0,
      expected_count: 2,
      memory_ids: [],
      confirmation: "DEPRECATE 2",
    },
  ]);
});

for (const mode of ["access", "denied", "revision"]) {
  test("historical repair removes old details on " + mode, async ({ page }) => {
    const { trigger, dialog, inventory, writes } = await repairView(page);
    await trigger.click();
    await expect(dialog).toContainText("Original decision");
    await dialog.getByRole("checkbox").check();
    if (mode === "access")
      await page.evaluate(() =>
        window.feed.dispatchEvent(new MessageEvent("access", { data: "{}" })),
      );
    else {
      if (mode === "denied") inventory.denied = true;
      else
        inventory.progress = { ...inventory.progress, projection_revision: 1 };
      await dialog.getByText("Load more").click();
    }
    await expect(dialog).toHaveCount(0);
    await expect(
      page.getByText("Historical Iris", { exact: false }),
    ).toHaveCount(0);
    expect(writes).toEqual([]);
  });
}

test("historical repair whole-domain confirmation is scoped to its review", async ({
  page,
}) => {
  const { trigger, dialog } = await repairView(page);
  const writes = [];
  page.on("request", (r) => {
    if (r.method() === "POST") writes.push(r.url());
  });
  await trigger.click();
  await dialog.getByText("Domain access and ownership").click();
  await dialog
    .getByRole("combobox", { name: "Exact domain", exact: true })
    .selectOption("Design");
  await dialog
    .getByLabel("Agent that needs authority")
    .selectOption("b".repeat(64));
  const transfer = dialog.getByRole("button", {
    name: "Transfer whole domain ownership",
  });
  await transfer.click();
  const prompt = page.getByRole("alertdialog");
  await expect(prompt).toContainText("b".repeat(64));
  await expect(prompt).toContainText("Existing grants");
  await page.keyboard.press("Escape");
  await expect(prompt).toHaveCount(0);
  await expect(transfer).toBeFocused();
  await transfer.click();
  await expect(prompt).toBeVisible();
  await page.evaluate(() =>
    window.feed.dispatchEvent(new MessageEvent("access", { data: "{}" })),
  );
  await expect(prompt).toHaveCount(0);
  await expect(dialog).toHaveCount(0);
  await expect(trigger).toBeEnabled();
  expect(writes).toEqual([]);
});

const importSample = {
  source: "sage-backup",
  total: 2,
  import_id: "single-use",
  progress_id: "batch",
  previews: [
    { domain: "review", content: "First observation" },
    { domain: "project", content: "Next observation" },
  ],
  errors: ["Forgotten memory excluded"],
};
async function importPanel(page) {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  const trigger = page.locator('[aria-label^="Import -"]');
  const menu = page.getByRole("button", { name: "Menu", exact: true });
  if (await menu.isVisible()) await menu.click();
  await trigger.focus();
  await trigger.press("Enter");
  const panel = page.locator(".mx-import");
  await expect(panel.locator(".mi-pick")).toBeFocused();
  const upload = async () => {
    await panel.locator("input").setInputFiles({
      name: "notes.jsonl",
      mimeType: "text/plain",
      buffer: Buffer.from("sample"),
    });
    await expect(panel).toContainText("notes.jsonl");
    await panel.getByText("Preview file").click();
  };
  return { panel, trigger, upload, send };
}
for (const width of [720, 390]) {
  test(`explorer import keeps the next note in focus on review and receipt at ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 520 });
    const { panel, upload } = await importPanel(page);
    const errors = Array.from({ length: 102 }, (_, i) => `Warning number ${i}.`);
    await page.route("**/dashboard/import/preview", route =>
      route.fulfill({ json: { ...importSample, errors } }),
    );
    await page.route("**/dashboard/import/confirm", route =>
      route.fulfill({ json: {
        source: "sage-backup", progress_id: "batch", imported: 2, skipped: 0, errors,
        outcomes: { local: 2, committed: 0, proposed: 0, other: 0, rejected: 0, unknown: 0 },
      } }),
    );
    await upload();
    const checkNotes = async () => {
      const more = panel.getByRole("button", { name: "Show more notes" });
      for (const i of [50, 100]) {
        await more.press("Enter");
        const next = panel.getByText(errors[i], { exact: true });
        await expect(next).toBeFocused();
        await expect(next).toBeInViewport({ ratio: 1 });
        expect(await next.evaluate(el =>
          el.getBoundingClientRect().top >= el.closest("dialog").querySelector("header").getBoundingClientRect().bottom,
        )).toBe(true);
      }
    };
    await checkNotes();
    await panel.locator(".mi-confirm").press("Enter");
    await expect(panel.locator("h2")).toHaveText("Check import results");
    await expect(panel.locator("h2")).toBeFocused();
    await checkNotes();
  });
}

test("explorer import explains separate backups before upload in both views", async ({
  page,
}) => {
  const { panel } = await importPanel(page);
  const requests = [];
  page.on("request", (req) => {
    if (req.url().includes("/dashboard/import/")) requests.push(req.url());
  });
  const sample = (name) => ({
    name,
    mimeType: "text/plain",
    buffer: Buffer.from("sample"),
  });
  const drop = (target, name) =>
    target.evaluate((el, name) => {
      const dataTransfer = new DataTransfer();
      dataTransfer.items.add(new File(["sample"], name));
      el.dispatchEvent(
        new DragEvent("drop", {
          dataTransfer,
          bubbles: true,
          cancelable: true,
        }),
      );
    }, name);
  const input = panel.locator("input");
  for (const name of [
    "full.tar.gz",
    "full.tar.gz.manifest.json",
    "sage-backup-manifest.json",
  ]) {
    await input.setInputFiles(sample(name));
    await expect(panel.getByRole("alert")).toContainText("choose the .jsonl");
  }
  await drop(panel.locator(".mi-pick"), "sage-secrets.zip");
  await expect(panel.getByRole("alert")).toContainText("Keep local Secrets");
  await expect(panel.getByText("Preview file")).toHaveCount(0);
  await panel.getByText("Open classic Import").click();
  const classic = page.locator(".drop-zone");
  const scan = page.getByRole("button", { name: "Scan File" });
  await classic.locator("input").setInputFiles(sample("notes.jsonl"));
  await expect(scan).toBeEnabled();
  await drop(classic, "full.TGZ");
  await expect(scan).toBeDisabled();
  await expect(page.locator(".import-error")).toContainText(
    "choose the .jsonl",
  );
  await classic.locator("input").setInputFiles(sample("vault.key"));
  await expect(page.locator(".import-error")).toContainText(
    "Keep local Secrets",
  );
  await expect(scan).toBeDisabled();
  await classic.locator("input").setInputFiles(sample("notes.jsonl"));
  await expect(scan).toBeEnabled();
  await expect(page.locator(".import-error")).toHaveCount(0);
  expect(requests).toEqual([]);
});
test("explorer import correlates live progress and waits for the reviewed receipt", async ({
  page,
}) => {
  const { panel, trigger, upload } = await importPanel(page);
  await panel.locator("summary").click();
  await expect(panel.locator("dt")).toHaveCount(7);
  let release,
    posts = 0;
  await page.route("**/dashboard/import/preview", (r) =>
    r.fulfill({ json: importSample }),
  );
  await page.route("**/dashboard/import/confirm", async (r) => {
    posts++;
    expect(r.request().postDataJSON()).toEqual({ import_id: "single-use" });
    await new Promise((done) => (release = done));
    await r.fulfill({
      json: {
        progress_id: "batch",
        source: "sage-backup",
        imported: 1,
        skipped: 1,
        errors: ["Domain unavailable"],
      },
    });
  });
  await upload();
  await expect(panel).toContainText("Forgotten memory excluded");
  await expect(panel).toContainText("create duplicates");
  expect(posts).toBe(0);
  await panel.getByText("Restore 2 memories").click();
  await expect.poll(() => !!release).toBe(true);
  const emit = (id, imported, phase = "processing") =>
    page.evaluate(
      (data) =>
        window.feed.dispatchEvent(
          new MessageEvent("import", { data: JSON.stringify({ data }) }),
        ),
      { progress_id: id, total: 2, imported, skipped: 0, phase },
    );
  await emit("batch", 1);
  await emit("other", 2, "complete");
  await expect(panel).toContainText("1 of 2 processed");
  await emit("batch", 2, "complete");
  await expect(panel).toContainText("Waiting for the final response");
  release();
  await expect(panel).toContainText("1 imported · 1 skipped");
  await expect(panel).toContainText("Domain unavailable");
  await panel.getByText("Choose another file").click();
  await upload();
  await expect(panel).toContainText("First observation");
  expect(posts).toBe(1);
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
});

for (const [outcome, message] of [
  [410, "Preview expired"],
  [403, "permission"],
  ["lost", "outcome unknown"],
  ["wrong", "outcome unknown"],
  ["inconsistent", "outcome unknown"],
]) {
  test(
    "explorer import never repeats confirmation: " + outcome,
    async ({ page }) => {
      const { panel, upload, send } = await importPanel(page);
      let posts = 0;
      await page.route("**/dashboard/import/preview", (r) =>
        r.fulfill({ json: importSample }),
      );
      await page.route("**/dashboard/import/confirm", (r) => {
        posts++;
        if (outcome === "lost") return r.abort();
        if (outcome === "inconsistent")
          return r.fulfill({
            json: {
              source: "sage-backup",
              progress_id: "batch",
              imported: 2,
              skipped: 0,
              outcomes: {
                committed: 1,
                proposed: 0,
                other: 0,
                local: 0,
                rejected: 0,
                unknown: 0,
              },
            },
          });
        if (outcome === "wrong")
          return r.fulfill({
            json: {
              progress_id: "other",
              source: "sage-backup",
              imported: 2,
              skipped: 0,
            },
          });
        return r.fulfill({ status: outcome, json: { error: "failed" } });
      });
      await upload();
      await panel.getByText("Restore 2 memories").click();
      await expect(panel.getByRole("alert")).toContainText(message);
      await expect(panel).not.toContainText("First observation");
      await expect(panel.locator(".mi-confirm")).toHaveCount(0);
      await send("access");
      await expect(panel).toHaveCount(0);
      expect(posts).toBe(1);
    },
  );
}
test("explorer import discards previews on access changes and explains invalid files", async ({
  page,
}) => {
  const { panel, upload, send } = await importPanel(page);
  let count = 0;
  await page.route("**/dashboard/import/preview", (r) =>
    ++count === 1
      ? r.fulfill({
          status: 422,
          json: {
            message: "No active memories",
            suggestion: "Choose another backup.",
          },
        })
      : r.fulfill({ json: importSample }),
  );
  await upload();
  await expect(panel).toContainText(
    "No active memories Choose another backup.",
  );
  await panel.getByText("Choose another file").click();
  await upload();
  await expect(panel).toContainText("First observation");
  await send("access");
  await expect(panel).toHaveCount(0);
});

test("explorer import distinguishes submitted memories from votes and uncertain outcomes", async ({
  page,
}) => {
  const { panel, upload } = await importPanel(page);
  const previews = Array.from({ length: 6 }, (_, i) => ({
    domain: "project",
    content: "Observation " + i,
  }));
  await page.route("**/dashboard/import/preview", (r) =>
    r.fulfill({
      json: {
        ...importSample,
        total: 6,
        previews,
        errors: ["Repeated content in this file"],
      },
    }),
  );
  await page.route("**/dashboard/import/confirm", (r) =>
    r.fulfill({
      json: {
        progress_id: "batch",
        source: "sage-backup",
        imported: 3,
        skipped: 3,
        outcomes: {
          proposed: 2,
          committed: 1,
          local: 0,
          other: 0,
          rejected: 1,
          unknown: 1,
        },
      },
    }),
  );
  await upload();
  await expect(panel).toContainText("Repeated content");
  await panel.getByText("Restore 6 memories").click();
  await expect(panel.locator(".mi-receipt li")).toHaveText([
    "Committed1",
    "Awaiting a vote2",
    "Submission rejected1",
    "Outcome unknown1",
    "Skipped or not attempted1",
  ]);
  await expect(panel.getByRole("alert")).toContainText("Check the library");
});
test("explorer import cancellation discards a late preview before the next file", async ({
  page,
}) => {
  const { panel, upload } = await importPanel(page);
  let release;
  await page.route("**/dashboard/import/preview", async (r) => {
    if (!release) {
      await new Promise((done) => (release = done));
      await r.fulfill({ json: importSample }).catch(() => {});
    } else
      await r.fulfill({
        json: {
          ...importSample,
          source: "claude",
          import_id: "next",
          progress_id: "next-batch",
        },
      });
  });
  await upload();
  await expect.poll(() => !!release).toBe(true);
  await panel.getByText("Cancel preview").click();
  await upload();
  await expect(panel.getByText("Import 2 memories")).toBeVisible();
  release();
  await expect(panel).not.toContainText("Review restore");
});

async function pairingShell(page) {
  await page.setViewportSize({ width: 390, height: 844 });
  const errors = [],
    writes = [];
  page.on("pageerror", (e) => errors.push(e.message));
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  await page.route("**/settings/federation", (r) =>
    r.fulfill({ json: { enabled: true, configurable: true } }),
  );
  await page.route("**/dashboard/federation/**", (r) => {
    const path = new URL(r.request().url()).pathname.split("/federation/")[1];
    if (r.request().method() !== "GET") writes.push(path);
    return r.fulfill({
      json:
        {
          connections: { connections: [], local_chain_id: "north" },
          readiness: { ready: true },
          "lan-endpoint": { suggested_endpoint: "https://north.example:9443" },
          "join/routes": {
            state: "ready",
            candidates: [{ kind: "direct", ready: true }],
          },
          "join/host/create": {
            session_id: "test-host",
            otpauth_uri: "fixture-code",
          },
          "join/host/test-host": {
            guest_chain: "south",
            guest_name: "Research laptop",
            code_g: "123456",
          },
        }[path] || {},
    });
  });
  return { send, writes, errors };
}

test("Federation join-network entry uses the authenticated ceremony and restores focus", async ({
  page,
}) => {
  const { errors } = await pairingShell(page);
  const calls = { start: [], cancel: [] };
  await page.route("**/network/join/guest/start", (route) => {
    calls.start.push(route.request().postDataJSON());
    return route.fulfill({ json: { attempt_id: calls.start[0].attempt_id, sas: "482913" } });
  });
  await page.route("**/network/join/guest/status?*", (route) =>
    route.fulfill({
      json: {
        state: "awaiting_approval",
        sas: "482913",
        attempt_id: calls.start[0].attempt_id,
      },
    }),
  );
  await page.route("**/network/join/guest/cancel", (route) => {
    calls.cancel.push(route.request().postDataJSON());
    return route.fulfill({ json: { state: "cancelled", attempt_id: calls.start[0].attempt_id } });
  });

  const button = (name) => page.getByRole("button", { name });
  await button(/^Connect agent$/).click();
  await button(/Pair independent SAGE networks/).click();
  const federation = page.getByRole("dialog", {
    name: "Federation",
    exact: true,
  });
  const openJoin = federation.getByRole("button", {
    name: "Join a SAGE network",
    exact: true,
  });
  await expect(openJoin).toBeVisible();
  await expect(federation).toContainText(
    "To add this computer to another SAGE network",
  );
  expect(
    await federation
      .locator(".fed-page")
      .evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBe(true);

  await openJoin.click();
  const join = page.getByRole("dialog", {
    name: "Join a SAGE network",
    exact: true,
  });
  await expect(join).toBeFocused();
  await expect(join).toContainText("Your stored memories are kept");
  await expect(join).toContainText(
    "export a backup from Settings → Maintenance first",
  );
  await expect(
    join.getByLabel("Pairing code from the host"),
  ).toBeVisible();
  const submit = join.getByRole("button", { name: "Join", exact: true });
  await expect(submit).toBeDisabled();
  await join.getByLabel("Pairing code from the host").fill("sage-pair-token");
  await submit.click();
  await expect(join).toContainText("482913");
  await expect(join).toContainText("Waiting for the host to approve");
  await expect(join.getByRole("status")).toBeFocused();
  expect(calls.start).toEqual([{ token: "sage-pair-token", attempt_id: expect.stringMatching(/^[0-9a-f]{32}$/) }]);
  await expect(join).not.toContainText(/terminal|sage-gui pair/i);

  await page.keyboard.press("Escape");
  await expect(join).toHaveCount(0);
  expect(calls.cancel).toEqual([{ attempt_id: calls.start[0].attempt_id }]);
  await expect(
    page.getByRole("button", { name: "Join a SAGE network", exact: true }),
  ).toBeFocused();
  expect(errors).toEqual([]);
});

test("standalone Federation page opens join-network setup and restores focus", async ({
  page,
}) => {
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await libraryShell(page);
  await page.route("**/settings/federation", (route) =>
    route.fulfill({ json: { enabled: false, configurable: true } }),
  );
  const requests = [];
  await page.route("**/network/join/guest/**", (route) => {
    requests.push(route.request().method());
    return route.abort();
  });
  await page.goto("http://explorer.test/ui/#/federation");
  await expect(
    page.getByRole("heading", { name: "Federation", exact: true, level: 1 }),
  ).toBeVisible();
  await expect(
    page.getByText(
      "You can still join this computer to another SAGE network with a pairing code.",
    ),
  ).toBeVisible();
  const openJoin = page.getByRole("button", {
    name: "Join a SAGE network",
    exact: true,
  });
  await openJoin.click();
  const join = page.getByRole("dialog", {
    name: "Join a SAGE network",
    exact: true,
  });
  await expect(join).toBeFocused();
  await expect(join.getByLabel("Pairing code from the host")).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(join).toHaveCount(0);
  await expect(openJoin).toBeFocused();
  expect(requests).toEqual([]);
  expect(errors).toEqual([]);
});

test("locking from the enlarged federation code hides it without confirming or cancelling pairing", async ({ page }) => {
  const { writes, errors } = await pairingShell(page);
  const pending = Promise.withResolvers();
  await page.route("**/dashboard/auth/lock", route => pending.resolve(route));
  const button = name => page.getByRole("button", { name });
  await button(/^Connect agent$/).click();
  await button(/Pair independent SAGE networks/).click();
  await button(/Create a connection code/).click();
  await button("Show connection code").click();
  await button("Enlarge connection QR code").click();
  const code = page.getByRole("dialog", { name: "Enlarged connection QR code" });
  // QRCode replaces the visible canvas with a PNG asynchronously.
  const symbol = code.locator(".fed-qr-lightbox-canvas img[src]");
  await symbol.evaluate((image) => image.decode());
  await expect(symbol).toHaveAccessibleName("SAGE connection QR code");
  await expect(symbol).toBeInViewport({ ratio: 1 });
  const payload = await symbol.evaluate((image) => {
    const canvas = document.createElement("canvas");
    canvas.width = image.width;
    canvas.height = image.height;
    const ctx = canvas.getContext("2d");
    ctx.drawImage(image, 0, 0, canvas.width, canvas.height);
    const pixels = ctx.getImageData(0, 0, canvas.width, canvas.height);
    return window.jsQR(pixels.data, pixels.width, pixels.height)?.data;
  });
  expect(payload).toBe("fixture-code");
  await symbol.hover();
  await expect(page.locator('.fed-qr [title="fixture-code"]')).toHaveCount(0);
  await expect(page.getByRole("tooltip").filter({ hasText: "fixture-code" })).toHaveCount(0);
  await expect(code.getByRole("button", { name: "Close code" })).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(code.getByRole("button", { name: "Lock CEREBRUM" })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(code.getByRole("button", { name: "Close code" })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(code.getByRole("button", { name: "Lock CEREBRUM" })).toBeFocused();
  await page.keyboard.press("Enter");
  const request = await pending.promise;
  await expect(page.locator(".fed-qr, .mx-setup, .memory-explorer")).toHaveCount(0);
  await request.fulfill({ json: { ok: true, locked: true } });
  await expect(page.getByLabel("Vault passphrase")).toBeFocused();
  expect(writes).toEqual(["join/host/create"]);
  expect(errors).toEqual([]);
});

test("Federation host does not claim cancellation when activation has started", async ({ page }) => {
  const { writes, errors } = await pairingShell(page);
  await page.route("**/join/host/test-host/abort", route => {
    writes.push("join/host/test-host/abort");
    return route.fulfill({ status: 409, json: { error: "confirmation in progress" } });
  });
  const button = name => page.getByRole("button", { name });
  await button(/^Connect agent$/).click();
  await button(/Pair independent SAGE networks/).click();
  await button(/Create a connection code/).click();
  await button("Show connection code").click();
  await button("Paste a connection code").click();
  await page.getByLabel("Paste a federation connection code").fill("fixture-return");
  await button("Use this code").click();
  await button("No - stop").click();
  await expect(page.getByRole("heading", { name: "Cancellation not confirmed" })).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(button(/Create a connection code/)).toBeVisible();
  expect(writes).toEqual(["join/host/create", "join/host/scan-return", "join/host/test-host/abort"]);
  expect(errors).toEqual([]);
});

for (const outcome of ["pending confirmation", "lost response", "failed cancellation"]) {
  test(`Federation guest recovers from ${outcome}`, async ({ page }) => {
    const { writes, errors } = await pairingShell(page);
    const agreement = {
      session_id: "guest-1",
      endpoint: "https://north.example:9443",
      host_scope: { max_clearance: 4, allowed_domains: [], mode: "exchange", direction: "both" },
    };
    const first = Promise.withResolvers();
    const confirmations = [];
    await page.route("**/dashboard/federation/join/guest/**", (route) => {
      const request = route.request();
      const path = new URL(request.url()).pathname.split("/guest/")[1];
      if (request.method() === "POST") writes.push(path);
      if (path === "scan") return route.fulfill({
        json: { session_id: "guest-1", host_name: "Research laptop", return_uri: "fixture-return" },
      });
      if (path === "request") return route.fulfill({ json: { code_g: "123456", code_h: "654321" } });
      if (path === "guest-1/status") return route.fulfill({
        // A host status alone can't complete the guest's own agreement.
        json: { host_approved: true, host_scope: agreement.host_scope, active: outcome === "pending confirmation" },
      });
      if (path === "confirm") {
        confirmations.push(request.postDataJSON());
        if (confirmations.length === 1) return first.resolve(route);
        return route.fulfill({ json: { status: "active" } });
      }
      if (path === "guest-1/abort") return route.fulfill({ status: 502, json: { error: "dropped" } });
      return route.fallback();
    });

    const button = (name) => page.getByRole("button", { name });
    await button(/^Connect agent$/).click();
    await button(/Pair independent SAGE networks/).click();
    await button(/I have a connection code/).click();
    const panel = page.getByRole("dialog", { name: "Federation", exact: true });
    await button("Paste a connection code").click();
    await panel.getByLabel("Paste a federation connection code").fill("fixture-host");
    await button("Use this code").click();
    await button(/They used my code/).click();
    await panel.getByLabel("Type the number on their screen").fill("654321");
    const stop = button("No - stop");
    if (outcome === "failed cancellation") {
      await stop.click();
      await expect(panel.getByRole("heading", { level: 3, name: "Cancellation not confirmed" })).toBeFocused();
      await expect(panel).not.toContainText(/nothing was changed|nothing was shared|stopped locally/i);
      expect(writes).toEqual(["scan", "request", "guest-1/abort"]);
    } else {
      await button("Yes - connect").dblclick();
      const reply = await first.promise;
      if (outcome === "lost response") await reply.abort();
      else await reply.fulfill({ status: 502, json: { status: "confirmation_pending", error: "dropped" } });
      await expect(panel.getByRole("heading", { level: 3, name: "Confirmation pending" })).toBeFocused();
      await expect(stop).toHaveCount(0);
      await expect(panel).not.toContainText("You're connected");
      const retry = button("Retry confirmation");
      await expect(retry).toBeEnabled();
      expect(confirmations).toEqual([agreement]);
      if (outcome === "lost response") {
        await expect(panel).toContainText("The connection may already be saved");
        await expect(panel).not.toContainText("This SAGE has saved the connection");
        await button("Back to Federation").click();
        await expect(button(/I have a connection code/)).toBeVisible();
        expect(writes).toEqual(["scan", "request", "confirm"]);
      } else {
        await expect(panel).toContainText("This SAGE has saved the connection");
        const progress = panel.getByRole("list", { name: "Connection progress" });
        await expect(progress.getByRole("listitem")).toHaveCount(3);
        await expect(progress.locator('[aria-current="step"]')).toContainText("Verify together");
        // The global primary-button color used to override setup's white text on blue.
        await page.addScriptTag({ content: readFileSync(AXE_PATH, "utf8") });
        const violations = await panel.locator(".fed-wizard").evaluate(async (wizard) => {
          const report = await window.axe.run(wizard, {
            runOnly: { type: "tag", values: ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa"] },
          });
          return report.violations.map(({ id, nodes }) => [id, nodes.map(node => node.target)]);
        });
        expect(violations).toEqual([]);
        await retry.click();
        await expect(panel.getByRole("heading", { name: "You're connected to Research laptop" })).toBeVisible();
        await expect(panel).not.toContainText(/Confirmation pending|has saved the connection|dropped/);
        expect(confirmations).toEqual([agreement, agreement]);
        expect(writes).toEqual(["scan", "request", "confirm", "confirm"]);
      }
    }
    expect(errors).toEqual([]);
  });
}

test("Explorer federation setup preserves the selected memory through code review and cancellation", async ({
  page,
}) => {
  const { send, writes, errors } = await pairingShell(page);
  const btn = (name) => page.getByRole("button", { name });
  const search = page.getByRole("searchbox", {
    name: "Search loaded memories",
  });
  await search.fill("Atlas");
  await page.locator(".mx-list").getByText("First observation").click();
  const trigger = btn(/^Connect agent$/);
  await trigger.click();
  const pair = btn(/Pair independent SAGE networks/);
  await pair.click();
  const panel = page.getByRole("dialog", { name: "Federation", exact: true });
  await expect(panel).toBeFocused();
  const fits = () =>
    panel
      .locator(".fed-page")
      .evaluate((el) => el.scrollWidth <= el.clientWidth);
  await expect(btn(/I have a connection code/)).toBeVisible();
  expect(await fits()).toBe(true);
  await btn(/I have a connection code/).click();
  await expect(
    panel.getByRole("heading", { name: "Use a connection code" }),
  ).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(
    panel.getByRole("heading", { name: "Federation", exact: true }),
  ).toBeFocused();
  await btn(/Create a connection code/).click();
  expect(writes).toEqual([]);
  await btn("Show connection code").click();
  const qr = btn("Enlarge connection QR code");
  await qr.click();
  await page.keyboard.press("Escape");
  await expect(qr).toBeFocused();
  const larger = btn(/Make it bigger/);
  await larger.press("Enter");
  await btn("Close code").press("Enter");
  await expect(larger).toBeFocused();
  expect(await fits()).toBe(true);
  await btn(/Paste a connection code/).click();
  await panel
    .getByLabel("Paste a federation connection code")
    .fill("fixture-return");
  await btn("Use this code").click();
  await expect(
    panel.getByText("Research laptop", { exact: true }),
  ).toBeVisible();
  await panel.getByLabel("Type the number on their screen").fill("111111");
  await expect(btn(/Yes, they match/)).toBeDisabled();
  expect(await fits()).toBe(true);
  await expect(panel.getByRole("alert")).toContainText("doesn't match");
  await page.keyboard.press("Escape");
  await btn("Return to map").click();
  expect(writes).toEqual([
    "join/host/create",
    "join/host/scan-return",
    "join/host/test-host/abort",
  ]);
  await expect(trigger).toBeFocused();
  await expect(search).toHaveValue("Atlas");
  await expect(page.locator("aside blockquote")).toHaveText(
    "First observation",
  );
  await trigger.click();
  await pair.click();
  await btn(/Back to setup/).click();
  await expect(pair).toBeVisible();
  await pair.click();
  await expect(panel).toBeFocused();
  await send("access");
  await expect(panel).toHaveCount(0);
  await expect(trigger).toBeFocused();
  expect(errors).toEqual([]);
});

async function openSharingEditor(
  page,
  domains,
  rules = [],
  topics = ["shared"],
  versions = { sharing: "original", copies: "initial" },
) {
  await liveShell(page, (r) => r.fulfill({ json: graph }));
  let offered = true;
  const writes = [];
  await page.route("**/settings/federation", (r) =>
    r.fulfill({ json: { enabled: true } }),
  );
  await page.route("**/dashboard/federation/**", (r) => {
    const path = new URL(r.request().url()).pathname.split("/federation/")[1];
    if (r.request().method() !== "GET") {
      writes.push(path);
      return r.fulfill({
        json: path.endsWith("/permissions")
          ? {
              remote_chain_id: "other",
              local_permissions: r.request().postDataJSON().permissions,
            }
          : { remote_chain_id: "south" },
      });
    }
    const grant = offered
      ? topics.map((domain) => ({ domain, read: true, copy: true }))
      : [];
    return r.fulfill({
      json:
        {
          connections: {
            connections: [
              {
                remote_chain_id: "south",
                peer_name: "South",
                status: "active",
                local_role: "host",
              },
            ],
            local_chain_id: "north",
          },
          readiness: { ready: true },
          "shareable-domains": {
            domains,
          },
          "connections/south/status": {
            reachable: true,
            capabilities: ["federated-node-messaging-v1"],
            peer_rbac_grant: { domains: grant },
          },
          "connections/south/permissions": {
            remote_chain_id: "south",
            sharing_version: versions.sharing,
            local_permissions: rules,
            remote_known: true,
            remote_permissions: grant,
          },
          "connections/south/sync": {
            remote_chain_id: "south",
            subscription_version: versions.copies,
            subscribe_domains: versions.saved ?? [],
          },
        }[path] || {},
    });
  });
  const button = (name) => page.getByRole("button", { name }).first();
  await button(/^Connect agent$/).click();
  await button(/Pair independent SAGE networks/).click();
  await page.locator(".fed-conn-expand").click();
  await page.locator(".fed-memory-settings > summary").click();
  return { button, writes, withdraw: () => (offered = false) };
}

test("traffic history rechecks the pair and survives log eviction without switching agents", async ({page}) => {
  const { writes } = await openSharingEditor(page, []);
  const explore = page.locator("summary").filter({hasText:"Explore agents"});
  await explore.waitFor();
  const board = page.locator(".fed-connectome");
  if (!(await board.isVisible())) await explore.click();
  const reads = [];
  let denied = false;
  await page.route("**/dashboard/pipeline?**", r => {
    const q = new URL(r.request().url()).searchParams;
    const participant = Object.fromEntries(["agent_id","direction","peer_id","remote_chain_id"].map(k => [k,q.get(k)]));
    reads.push(participant);
    return denied ? r.fulfill({status:403}) : r.fulfill({json:{participant, status:q.get("status"), has_more:false,
      items:[{pipe_id:"saved",from_agent:"local",to_agent:"other",destination_chain_id:"south",
        payload:"Retained conversation",status:"pending",created_at:"2026-01-01T00:00:00Z"}]}});
  });
  const emit = source => page.evaluate(source => {
    const items = source ? [{id:"reply:saved",direction:"inbound",kind:"result",state:"received",
      chain_id:"south",source,target:"local",at:new Date().toISOString()}] : [];
    window.feed.dispatchEvent(new MessageEvent("federation_activity",{data:JSON.stringify({items})}));
  }, source);
  await emit("other");
  const shortcut = board.getByRole("button",{name:/View retained conversation/});
  await expect(shortcut).toBeVisible();
  expect(reads).toEqual([]);
  await shortcut.press("Enter");
  const dialog = board.getByRole("dialog",{name:"Network conversation"});
  await expect(dialog).toContainText("Retained conversation");
  expect(reads[0]).toEqual({agent_id:"local",peer_id:"other",remote_chain_id:"south",direction:"network"});
  // Older nodes may ignore the activity filter and echo only the conversation.
  const find = dialog.getByRole("button",{name:"Find linked message"});
  await dialog.getByLabel("Delivery status").selectOption("pending");
  await dialog.getByRole("searchbox").fill("Retained");
  await find.press("Enter");
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText("Retained conversation");
  await dialog.getByRole("button",{name:"Back to conversation"}).click();
  await expect(dialog).toContainText("Retained conversation");
  await expect(find).toBeFocused();
  await expect(dialog.getByLabel("Delivery status")).toHaveValue("pending");
  await expect(dialog.getByRole("searchbox")).toHaveValue("Retained");
  await emit(null);
  await expect(board.locator(".fc-activity-row")).toHaveCount(0);
  await expect(dialog).toContainText("Remote agent · other");
  await page.keyboard.press("Escape");
  await expect(board.getByLabel("Filter message log")).toBeFocused();
  denied = true;
  await emit("other");
  await shortcut.press("Enter");
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText("Retained conversation");
  expect(writes).toEqual([]);
});

test("network tour fits a narrow screen and returns to the unchanged board", async ({ page }) => {
  const { writes } = await openSharingEditor(page, []);
  await page.setViewportSize({ width: 360, height: 560 });
  const explore = page.locator("summary").filter({ hasText: "Explore agents" });
  await explore.waitFor();
  const board = page.locator(".fed-connectome");
  if (!(await board.isVisible())) await explore.click();
  await board.getByRole("button", { name: "List", exact: true }).click();
  await board.getByRole("searchbox").fill("south");
  const start = board.getByRole("button", { name: "Network tour" });
  await start.press("Enter");
  const coach = board.locator(".mx-coach");
  for (const name of ["Choose how", "Who can find", "Check the connection", "Choose a network", "Read recent", "Trace a message"]) {
    await expect(coach.locator("h2")).toContainText(name);
    await expect.poll(() => coach.evaluate(card => {
      const box = card.getBoundingClientRect();
      const spot = card.parentElement.querySelector(".mx-spot").getBoundingClientRect();
      return box.left >= 0 && box.top >= 0 && box.right <= innerWidth + 1 &&
        box.bottom <= innerHeight + 1 && card.scrollWidth <= card.clientWidth + 1 &&
        spot.width > 0 && spot.height > 0 &&
        (spot.bottom <= box.top || spot.top >= box.bottom || spot.right <= box.left || spot.left >= box.right);
    })).toBe(true);
    await coach.locator(".mx-primary").press("Enter");
  }
  await expect(start).toBeFocused();
  await expect(board.getByRole("searchbox")).toHaveValue("south");
  await expect(board.getByRole("button", { name: "List", exact: true })).toHaveAttribute("aria-pressed", "true");
  expect(writes).toEqual([]);
});

test("federation board sends reviewed operator notes only to the selected local ID", async ({ page }) => {
  await page.clock.install();
  const { writes } = await openSharingEditor(page, []);
  const agent = { agent_id: "birch", name: "Birch", provider: "codex" };
  const contact = { ...agent, display_name: agent.name, available: true, accepting: true, authorization_mode: "node-messaging-v1" };
  const messages = [];
  let active = false, paused = false, listed = true;
  let origin = "south";
  await page.route("**/south/pipe-contacts*", r => r.fulfill({ json: {
    remote_chain_id: "south", remote_known: true,
    local_node_contacts: { contacts: listed ? [contact] : [] },
    remote_contacts: { paused, contacts: [{ ...contact, address: "birch@south" }] },
  } }));
  await page.route("**/pipeline/recipients", r => r.fulfill({ json: {
    agents: [{ ...agent, agent_id: "other" }, ...(active ? [agent] : [])],
  } }));
  await page.route("**/pipeline/send", r => {
    messages.push(r.request().postDataJSON());
    return r.fulfill({ status: 201, json: { pipe_id: "msg-board", to_agent: "birch", status: "pending" } });
  });
  await page.route("**/dashboard/pipeline?**", r => {
    const q = new URL(r.request().url()).searchParams;
    if (q.get("direction") === "network") {
      return r.fulfill({ json: {
        participant: Object.fromEntries(["agent_id", "direction", "peer_id", "remote_chain_id"].map(k => [k, q.get(k)])),
        items: [{ pipe_id: "remote", from_agent: "birch", to_agent: "birch", source_chain_id: origin,
          source_pipe_id: "original", payload: "Incoming report", status: "pending", created_at: "2026-01-01T00:00:00Z" }],
        has_more: false,
      } });
    }
    return r.fulfill({ json: {
      participant: { agent_id: q.get("agent_id"), direction: q.get("direction") },
      items: [{ pipe_id: "msg-board", from_agent: "operator", to_agent: "birch",
        created_at: "2026-01-01T00:00:00Z", payload: "Review draft", status: "pending" }],
      has_more: false,
    } });
  });
  // Load a fresh directory after opening the real federation screen.
  await page.getByRole("button", { name: "Return to map" }).click();
  await page.getByRole("button", { name: "Connect agent", exact: true }).click();
  await page.getByRole("button", { name: /Pair independent SAGE networks/ }).click();
  const explore = page.locator("summary").filter({ hasText: "Explore agents" });
  await explore.waitFor();
  const board = page.locator(".fed-connectome");
  if (!(await board.isVisible())) await explore.click();
  await board.getByRole("button", { name: "List", exact: true }).click();
  const entries = board.locator(".fc-list-agent");
  await expect(entries).toHaveCount(2);
  const start = board.getByRole("button", { name: "Message local agent" });
  await entries.last().press("Enter");
  await expect(start).toHaveCount(0);
  await expect(board.locator(".fc-inspector")).toContainText("Operator notes stay on this SAGE");
  const tour = board.getByRole("button", { name: "Network tour" });
  await tour.press("Enter");
  const coach = board.locator(".mx-tour");
  await coach.getByText("Practice sharing safely", { exact: false }).press("Enter");
  await expect(board.locator(".mx-practice h2")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(tour).toBeFocused();
  await tour.press("Enter");
  const next = coach.getByRole("button", { name: "Next" });
  await next.press("Enter");
  await expect(coach).toContainText("only changes your view");
  await next.press("Enter");
  await expect(coach).toContainText("Sharing can still be paused");
  await next.press("Enter");
  await expect(coach).toContainText("what this SAGE kept");
  await next.press("Enter");
  await expect(coach).toContainText("apply to the whole connection");
  await page.keyboard.press("ArrowLeft");
  await coach.getByText("Go to messaging contacts").press("Enter");
  const summary = board.locator(".fc-contacts > summary");
  await expect(summary).toBeFocused();
  expect(messages).toEqual([]);
  expect(writes).toEqual([]);
  await summary.press("Enter");
  const conversation = board.getByRole("button", { name: "View conversation" });
  await conversation.press("Enter");
  const remote = board.locator(".mx-evidence");
  await expect(remote).toContainText("Network · south");
  await expect(remote).toContainText("Remote agent · birch");
  await remote.locator("summary").click();
  await expect(remote).toContainText("Incoming report");
  origin = "other";
  await remote.getByText("Refresh records").click();
  await expect(remote.getByRole("alert")).toContainText("could no longer be verified");
  await expect(remote).not.toContainText("Incoming report");
  await page.keyboard.press("Escape");
  await expect(conversation).toBeFocused();
  origin = "south";
  await conversation.press("Enter");
  await expect(remote).toContainText("Incoming report");
  await remote.getByRole("searchbox").focus();
  listed = false;
  await page.clock.fastForward(10500);
  await expect(remote).toHaveCount(0);
  await expect(conversation).toHaveCount(0);
  await expect(summary).toBeFocused();
  await expect(board).not.toContainText("Incoming report");
  listed = true;
  await page.clock.fastForward(10500);
  await expect(conversation).toBeVisible();
  await expect(remote).toHaveCount(0);
  await conversation.press("Enter");
  await expect(remote).toContainText("Incoming report");
  await remote.getByRole("searchbox").focus();
  paused = true;
  await page.clock.fastForward(10500);
  await expect(board.locator(".fc-inspector")).toContainText("Messaging is paused");
  await expect(remote).toHaveCount(0);
  await expect(conversation).toHaveCount(0);
  await expect(board).not.toContainText("Incoming report");
  await expect(board.getByRole("status").filter({hasText:"Messaging is paused"})).toBeFocused();
  await entries.first().press("Enter");
  await start.press("Enter");
  const note = board.locator(".mx-note");
  await expect(note).toContainText("Recipient changed");
  await expect(note.locator("textarea")).toHaveCount(0);
  await page.keyboard.press("Escape");
  await expect(start).toBeFocused();
  active = true;
  await start.press("Enter");
  await expect(note).toContainText("Agent ID · birch");
  await expect(note.getByRole("combobox")).toHaveCount(0);
  await note.getByLabel("Note", { exact: true }).fill("Review draft");
  await note.getByText("Review note", { exact: true }).click();
  expect(messages).toEqual([]);
  await note.getByText("Send note", { exact: true }).click();
  await note.getByText("Find in history").click();
  const history = board.locator(".mx-evidence");
  await expect(history.getByRole("searchbox")).toHaveValue("msg-board");
  await expect(history.locator("summary")).toContainText("operator → birch");
  await history.locator("summary").click();
  await expect(history).toContainText("Review draft");
  await page.keyboard.press("Escape");
  await expect(start).toBeFocused();
  expect(messages).toEqual([{ to_agent: "birch", reviewed_recipient: agent, payload: "Review draft", intent: "note" }]);
  expect(writes).toEqual([]);
});

test("network tour covers selected network and selected local agent entry states without writes", async ({
  page,
}) => {
  const { writes } = await openSharingEditor(page, []);
  const contact = {
    agent_id: "birch", name: "Birch", display_name: "Birch", provider: "codex",
    available: true, accepting: true, authorization_mode: "node-messaging-v1",
  };
  await page.route("**/south/pipe-contacts*", r => r.fulfill({ json: {
    remote_chain_id: "south", remote_known: true,
    local_node_contacts: { contacts: [contact] },
    remote_contacts: { paused: false, contacts: [{ ...contact, address: "birch@south" }] },
  } }));
  await page.getByRole("button", { name: "Return to map" }).click();
  await page.getByRole("button", { name: "Connect agent", exact: true }).click();
  await page.getByRole("button", { name: /Pair independent SAGE networks/ }).click();
  const explore = page.locator("summary").filter({ hasText: "Explore agents" });
  await explore.waitFor();
  const board = page.locator(".fed-connectome");
  if (!(await board.isVisible())) await explore.click();
  await board.getByRole("button", { name: "List", exact: true }).click();

  // Entry state 1: selected remote network (.fc-vitals)
  await board.locator(".fc-list-node").last().press("Enter");
  await expect(board.locator(".fc-vitals")).toBeVisible();
  const tour = board.getByRole("button", { name: "Network tour" });
  await tour.press("Enter");
  const coach = board.locator(".mx-tour");
  const titlesNet = [];
  for (let i = 0; i < 10; i++) {
    titlesNet.push((await coach.locator("h2").textContent()).trim());
    const nextBtn = coach.getByRole("button", { name: /Next|Done/ });
    const label = (await nextBtn.textContent()).trim();
    await nextBtn.press("Enter");
    if (label === "Done") break;
  }
  expect(titlesNet).toContain("Check who runs this network");
  await expect(tour).toBeFocused();

  // Entry state 2: selected local agent (.fc-local-messages > .btn-primary + local contacts copy)
  await board.locator(".fc-list-agent").first().press("Enter");
  await expect(board.locator(".fc-local-messages > .btn-primary")).toBeVisible();
  await tour.press("Enter");
  const titlesLocal = [];
  let sawLocalContactsCopy = false;
  for (let i = 0; i < 10; i++) {
    titlesLocal.push((await coach.locator("h2").textContent()).trim());
    if ((await coach.textContent()).includes("Choose Check agent visibility under a network")) {
      sawLocalContactsCopy = true;
    }
    const nextBtn = coach.getByRole("button", { name: /Next|Done/ });
    const label = (await nextBtn.textContent()).trim();
    await nextBtn.press("Enter");
    if (label === "Done") break;
  }
  expect(titlesLocal).toContain("Send a note as yourself");
  expect(sawLocalContactsCopy).toBe(true);
  await expect(tour).toBeFocused();
  expect(writes).toEqual([]);
});

test("copy delivery retry uses the saved review and does not grant access twice", async ({
  page,
}) => {
  const { button } = await openSharingEditor(page, [
    { domain: "training", can_share: true },
  ]);
  const versions = [];
  await page.route("**/connections/south/permissions", (r) => {
    const body = r.request().postDataJSON();
    versions.push(body.expected_version);
    const pending = versions.length === 1;
    return r.fulfill({
      status: pending ? 409 : 200,
      json: {
        remote_chain_id: "south",
        sharing_version: "after-save",
        local_permissions: body.permissions,
        copy_alignment_pending: pending,
        policy_replaced: pending,
      },
    });
  });
  await page.getByLabel("Allow South to copy training").check();
  await button("Save what I share").click();
  await button("Grant access").click();
  await expect(page.getByRole("tabpanel").getByRole("alert")).toContainText(
    "Sharing rules saved",
  );
  await expect(
    page.getByRole("region", { name: "Unsaved changes" }),
  ).toHaveCount(0);
  await button("Retry copy delivery").click();
  await expect(button("Save what I share")).toBeDisabled();
  expect(versions).toEqual(["original", "after-save"]);
  await expect(page.getByRole("alertdialog")).toHaveCount(0);
});

test("older sharing controls show saved choices without allowing unsavable edits", async ({
  page,
}) => {
  const versions = { saved: ["budget"] };
  const { button, writes } = await openSharingEditor(
    page,
    [{ domain: "training", can_share: true }],
    [{ domain: "training", read: true }],
    ["budget", "reports"],
    versions,
  );
  const training = page.getByLabel("Allow South to read training");
  await expect(training).toBeChecked();
  await expect(training).toBeDisabled();
  await expect(
    page.getByText(/To edit these rules, update this SAGE/),
  ).toBeVisible();
  await page.getByRole("tab", { name: /What I receive/ }).click();
  const budget = page.getByLabel(/Save synchronized copies of budget/);
  await expect(budget).toBeChecked();
  await expect(budget).toBeDisabled();
  await expect(
    page.getByLabel(/Save synchronized copies of reports/),
  ).toBeDisabled();
  await expect(
    page.getByText(/Topics marked Save here can still receive copies/),
  ).toBeVisible();
  versions.copies = "updated";
  await page
    .locator(".fed-memory-settings")
    .getByRole("button", { name: "Refresh", exact: true })
    .click();
  await expect(budget).toBeEnabled();
  await budget.uncheck();
  await expect(button("Save copy choices")).toBeEnabled();
  await page.getByRole("tab", { name: /What I share/ }).click();
  await expect(training).toBeDisabled();
  expect(writes).toEqual([]);
});

test("unknown copy choices never look like an opt-out", async ({ page }) => {
  const versions = { sharing: "current", copies: "current", saved: [null] };
  const { writes } = await openSharingEditor(
    page,
    [{ domain: "training", can_share: true }],
    [],
    ["budget"],
    versions,
  );
  await expect(page.getByLabel("Allow South to read training")).toBeEnabled();
  await page.getByRole("tab", { name: /What I receive/ }).click();
  await expect(
    page.getByText("Unknown", { exact: true }).filter({ visible: true }),
  ).toBeVisible();
  const budget = page.getByLabel(/Save synchronized copies of budget/);
  await expect(budget).toHaveCount(0);
  const check = page.locator(".fed-topic-check");
  await check.locator("summary").click();
  await check.getByLabel("Exact topic name").fill("budget");
  await expect(check).toContainText("Save here: Choices not verified");
  versions.saved = ["budget"];
  await page
    .locator(".fed-memory-settings")
    .getByRole("button", { name: "Refresh", exact: true })
    .click();
  await expect(budget).toBeChecked();
  await expect(check).toContainText("Save here: Selected through budget");
  expect(writes).toEqual([]);
});

test("outdated copy choices reload independently and preserve the outgoing draft", async ({
  page,
}) => {
  const { button } = await openSharingEditor(
    page,
    [{ domain: "training", can_share: true }],
    [],
    ["budget", "reports"],
  );
  const outgoing = page.getByRole("tab", { name: /What I share/ });
  const incoming = page.getByRole("tab", { name: /What I receive/ });
  const training = page.getByLabel("Allow South to read training");
  await training.check();
  await incoming.click();
  const budget = page.getByLabel(/Save synchronized copies of budget/);
  const reports = page.getByLabel(/Save synchronized copies of reports/);
  await budget.check();
  const writes = [];
  let reloads = 0;
  await page.route("**/connections/south/sync", (r) => {
    if (r.request().method() === "GET") {
      if (++reloads === 1)
        return r.fulfill({
          status: 503,
          json: { error: "Copy choices unavailable" },
        });
      return r.fulfill({
        json: {
          remote_chain_id: "south",
          subscription_version: "current",
          subscribe_domains: ["reports"],
        },
      });
    }
    const body = r.request().postDataJSON();
    writes.push(body);
    if (writes.length === 1)
      return r.fulfill({ status: 412, json: { error: "Changed" } });
    return r.fulfill({
      json: {
        remote_chain_id: "south",
        subscription_version: "cleared",
        subscribe_domains: null,
      },
    });
  });
  const save = button("Save copy choices");
  await save.click();
  await button("Start sync").click();
  const reload = button("Discard incoming draft and reload");
  await expect(reload).toBeFocused();
  await expect(save).toBeDisabled();
  await reload.press("Enter");
  await expect(page.getByText("Copy choices unavailable")).toBeVisible();
  await expect(budget).toBeChecked();
  await expect(save).toBeDisabled();
  await reload.press("Enter");
  await expect(incoming).toBeFocused();
  const comparison = page.getByRole("region", {
    name: "Changes to saved copy choices",
  });
  await expect(comparison).toContainText("reports");
  await expect(comparison).toContainText("No direct rule → Save here");
  await expect(comparison).not.toContainText("budget");
  await expect(comparison.getByRole("button")).toHaveCount(0);
  await expect(reports).toBeChecked();
  await expect(budget).not.toBeChecked();
  await outgoing.click();
  await expect(training).toBeChecked();
  await incoming.click();
  await reports.uncheck();
  await expect(comparison).toHaveCount(0);
  await save.click();
  await expect(
    page.getByRole("region", { name: "Unsaved changes" }),
  ).toHaveCount(0);
  expect(writes).toEqual([
    { subscribe_domains: ["budget"], expected_version: "initial" },
    { subscribe_domains: [], expected_version: "current" },
  ]);
});

test("outdated sharing review reloads only outgoing rules before a fresh save", async ({
  page,
}) => {
  const { button } = await openSharingEditor(
    page,
    ["payroll", "training"].map((domain) => ({ domain, can_share: true })),
    [{ domain: "payroll", read: true }],
  );
  const incoming = page.getByRole("tab", { name: /What I receive/ });
  const outgoing = page.getByRole("tab", { name: /What I share/ });
  await incoming.click();
  const keep = page.getByLabel(/Save synchronized copies of shared/);
  await keep.check();
  await outgoing.click();
  const training = page.getByLabel("Allow South to read training");
  const payroll = page.getByLabel("Allow South to read payroll");
  await expect(payroll).toBeChecked();
  await training.check();
  const writes = [];
  await page.route("**/connections/south/permissions*", (r) => {
    if (r.request().method() === "GET")
      return r.fulfill({
        json: {
          remote_chain_id: "south",
          sharing_version: "revoked",
          local_permissions: [],
        },
      });
    const body = r.request().postDataJSON();
    writes.push(body);
    if (writes.length === 1)
      return r.fulfill({ status: 412, json: { error: "Changed" } });
    return r.fulfill({
      json: {
        remote_chain_id: "south",
        sharing_version: "saved",
        local_permissions: body.permissions,
      },
    });
  });
  const save = button("Save what I share");
  await save.click();
  await button("Grant access").click();
  const reload = button("Discard outgoing draft and reload");
  await expect(reload).toBeFocused();
  await expect(save).toBeDisabled();
  await expect(training).toBeChecked();
  expect(writes[0].expected_version).toBe("original");
  const check = page.locator(".fed-topic-check");
  await check.locator("summary").click();
  await check.getByLabel("Exact topic name").fill("payroll");
  await expect(check).toContainText("Sharing changed. Reload your rules");
  await reload.press("Enter");
  await expect(outgoing).toBeFocused();
  await expect(check).toContainText("Saved: No matching topic rule");
  const comparison = page.getByRole("region", {
    name: "Changes to saved sharing rules",
  });
  await expect(comparison).toContainText("payroll");
  await expect(comparison).toContainText("Read → No direct rule");
  await expect(comparison).not.toContainText("training");
  await expect(comparison.getByRole("button")).toHaveCount(0);
  await expect(payroll).not.toBeChecked();
  await expect(training).not.toBeChecked();
  await incoming.click();
  await expect(keep).toBeChecked();
  await outgoing.click();
  await training.check();
  await expect(comparison).toHaveCount(0);
  await save.click();
  await button("Grant access").click();
  await expect(save).toBeDisabled();
  await expect.poll(() => writes.length).toBe(2);
  expect(writes[1].expected_version).toBe("revoked");
  expect(writes[1].permissions.map((p) => p.domain)).toEqual(["training"]);
});

test("broad sharing names hidden topics and needs fresh consent for inherited Copy", async ({
  page,
}) => {
  const domains = [
    "finance",
    "finance.payroll",
    "finance.payroll.staff",
    "finance.training",
    "finance.already",
    "Finance.travel",
    "finances.salary",
    "*",
    ...Array.from({ length: 80 }, (_, i) => "accounts-" + i),
  ].map((domain) => ({ domain, can_share: true }));
  const { button, writes } = await openSharingEditor(page, domains, [
    { domain: "finance.training", read: true },
    { domain: "finance.already", read: true, copy: true },
  ]);
  await expect(
    page.getByLabel("Allow South to read *", { exact: true }),
  ).toBeDisabled();
  const filter = page.getByLabel("Filter existing domains");
  await filter.fill("finance");
  const read = page.getByLabel("Allow South to read finance", { exact: true });
  const copy = page.getByLabel("Allow South to copy finance", { exact: true });
  await read.check();
  const scope = page.locator(".fed-extra-scope");
  await expect(scope).toContainText("2 additional topics");
  await expect(scope).not.toContainText("finance.training");
  await copy.check();
  await filter.fill("accounts-");
  await expect(copy).toHaveCount(0);
  await expect(scope).toContainText("3 additional topics");
  await expect(scope).toContainText(
    "finance.payroll.staff · Read + Copy through finance",
  );
  await expect(scope).toContainText(
    "finance.training · Read + Copy through finance",
  );
  const dialog = page.getByRole("alertdialog");
  const include = dialog.getByRole("checkbox", {
    name: /Include the additional/,
  });
  const grant = dialog.getByRole("button", { name: "Grant access" });
  const save = button("Save what I share");
  await save.press("Enter");
  await expect(dialog).toContainText(
    "finance.payroll · Read + Copy through finance",
  );
  await expect(dialog).not.toContainText(
    /finance\.already|Finance\.travel|finances\.salary/,
  );
  await expect(grant).toBeDisabled();
  await expect(dialog.getByRole("button", { name: "Cancel" })).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(include).toBeFocused();
  await include.press("Space");
  await expect(grant).toBeEnabled();
  await page.keyboard.press("Escape");
  await expect(save).toBeFocused();
  await save.press("Enter");
  await expect(include).not.toBeChecked();
  await expect(grant).toBeDisabled();
  expect(writes).toEqual([]);
  await include.check();
  await grant.click();
  await expect.poll(() => writes).toEqual(["connections/south/permissions"]);
});

test("broad Save here reviews additional copies beyond the visible list without starting sync", async ({
  page,
}) => {
  const topics = [
    "finance",
    "finances.records",
    ...Array.from(
      { length: 81 },
      (_, i) => "finance.team" + String(i).padStart(2, "0"),
    ),
  ];
  const { button, writes } = await openSharingEditor(page, [], [], topics);
  await page.getByRole("tab", { name: /What I receive/ }).click();
  await page
    .getByLabel("Save synchronized copies of finance on this computer", {
      exact: true,
    })
    .check();
  const scope = page.locator(".fed-extra-scope");
  await expect(scope).toContainText("81 additional topics");
  await expect(scope.getByRole("listitem")).toHaveCount(10);
  await button("Show more changes").press("Enter");
  await expect(scope.getByRole("listitem")).toHaveCount(20);
  await button("Save copy choices").press("Enter");
  const dialog = page.getByRole("alertdialog");
  await expect(dialog).toContainText(
    "finance.team80 · Save here through finance",
  );
  await expect(dialog).not.toContainText("finances.records");
  await expect(
    dialog.getByRole("button", { name: "Start sync" }),
  ).toBeDisabled();
  await page.keyboard.press("Shift+Tab");
  await page.keyboard.press("Shift+Tab");
  const details = dialog.locator("p");
  await expect(details).toBeFocused();
  await page.keyboard.press("End");
  await expect
    .poll(() => details.evaluate((el) => el.scrollTop))
    .toBeGreaterThan(0);
  await page.keyboard.press("Escape");
  await button("Discard changes").click();
  await expect(scope).toHaveCount(0);
  expect(writes).toEqual([]);
});

test("Explorer federation distinguishes removing a rule from ending access", async ({
  page,
}) => {
  const domains = [
    ...Array.from({ length: 12 }, (_, i) => "accounts-" + i),
    "finance",
    "finance.payroll",
    "finance.payroll.staff",
    "finances.payroll",
    "Finance.payroll",
  ].map((domain) => ({ domain, can_share: true }));
  await page.addInitScript(() => localStorage.setItem("sage-tooltips", "0"));
  const { button, writes } = await openSharingEditor(page, domains, [
    { domain: "finance", read: true, copy: true },
    { domain: "finance.payroll", read: true },
  ]);
  const check = page.locator(".fed-topic-check");
  await check.locator("summary").press("Enter");
  const topic = check.getByLabel("Exact topic name");
  await topic.fill("Finance.payroll");
  await expect(check).toContainText("Saved: No matching topic rule");
  await topic.fill("finance.*");
  await expect(check).toContainText("Enter one topic");
  await topic.fill("finance.payroll.future");
  await expect(check).toContainText("Saved: finance.payroll (Read), finance (Read + Copy)");
  const read = (domain) =>
    page.getByLabel("Allow South to read " + domain, { exact: true });
  const changes = page.getByRole("region", { name: "Unsaved changes" });
  const filter = page.getByLabel("Filter existing domains");
  await expect(
    page.getByRole("button", { name: "Who can read these memories?" }),
  ).toHaveCount(0);
  await expect(page.getByText(/Your originals stay here/)).toContainText(
    "keep and back up copies",
  );
  await expect(read("finances.payroll")).toHaveAccessibleDescription("");
  await expect(read("Finance.payroll")).toHaveAccessibleDescription("");
  await expect(read("finance.payroll.staff")).not.toBeChecked();
  await expect(read("finance.payroll.staff")).toHaveAccessibleDescription(
    "Broader rules: finance.payroll (Read), finance (Read + Copy)",
  );
  await filter.fill("accounts-");
  await button("Allow read (12)").click();
  await filter.fill("payroll");
  await read("finance.payroll").uncheck();
  await expect(check).toContainText("After saving: finance (Read + Copy)");
  await expect(changes).toContainText("13 changes to save");
  await expect(changes.getByRole("listitem").first()).toContainText(
    "Broader rules after saving: finance (Read + Copy)",
  );
  await expect(read("finance.payroll.staff")).toHaveAccessibleDescription(
    "Broader rules after saving: finance (Read + Copy)",
  );
  await button("Discard changes").click();
  await filter.fill("");
  await read("finance").uncheck();
  await expect(changes).toContainText(
    "Separate rules remain for: finance.payroll",
  );
  await expect(changes).not.toContainText("finances.payroll");
  await read("finance.payroll").uncheck();
  await expect(check).toContainText("After saving: No matching topic rule");
  await expect(changes).not.toContainText("Separate rules remain");
  await expect(read("finance.payroll.staff")).toHaveAccessibleDescription("");
  await button("Discard changes").click();
  await expect(read("finance")).toBeChecked();
  expect(writes).toEqual([]);
});

test("Explorer federation keeps drafts after unconfirmed saves and blocks a withdrawn offer", async ({
  page,
}) => {
  const { button, writes, withdraw } = await openSharingEditor(page, [
    { domain: "review", can_share: true },
    ...Array.from({ length: 76 }, (_, i) => ({
      domain: "project-" + i,
      can_share: i !== 10,
    })),
  ]);
  const filter = page.getByLabel("Filter existing domains");
  const offer = button(/^Offer copy \(/);
  await expect(page.getByText(/Your originals stay here/)).toBeVisible();
  // Tab leaves the tablist from the selected tab, skipping its inactive sibling.
  const sharing = page.getByRole("tab", { name: /What I share/ });
  const help = button("Who can read these memories?");
  await sharing.press("Tab");
  await expect(help).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(sharing).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(help).toBeFocused();
  await expect(page.getByRole("tooltip")).toContainText(
    "chooses which of its agents",
  );
  await page.keyboard.press("Escape");
  await page
    .getByText(/Each rule includes current and future topics/)
    .getByRole("button", { name: "More information" })
    .focus();
  await expect(page.getByRole("tooltip")).toContainText(
    "cannot erase earlier copies or backups",
  );
  await page.keyboard.press("Escape");
  await expect(page.getByRole("tooltip")).toBeHidden();
  await filter.fill("project*");
  await expect(offer).toBeDisabled();
  await button("Show 1 more domain").click();
  await expect(offer).toBeEnabled();
  await filter.fill("*");
  await button("Show 2 more domains").click();
  await expect(offer).toBeDisabled();
  await filter.fill("project-1*");
  await expect(offer).toHaveText("Offer copy (10)");
  await offer.click();
  await expect(page.getByLabel("Allow South to read project-11")).toBeChecked();
  await expect(
    page.getByLabel("Allow South to copy project-10"),
  ).not.toBeChecked();
  await filter.fill("review");
  await expect(page.getByLabel("Allow South to read review")).not.toBeChecked();
  await button("Discard changes").click();
  expect(writes).toEqual([]);
  await page.getByLabel("Allow South to read review").check();
  await button("Save what I share").click();
  const grantReview = page.getByRole("alertdialog");
  await expect(grantReview).toContainText("South (south)");
  await expect(grantReview).toContainText("review · Read");
  await expect(grantReview).toContainText(
    "sharing with a network, not one person",
  );
  await grantReview.getByRole("button", { name: "Cancel" }).click();
  await expect(page.getByLabel("Allow South to read review")).toBeChecked();
  await button("Save what I share").click();
  await button("Grant access").click();
  await expect(
    page.getByText(/Could not confirm the saved permissions/),
  ).toBeVisible();
  const changes = page.getByRole("region", { name: "Unsaved changes" });
  await expect(changes).toContainText("review");
  await page.getByRole("tab", { name: /What I receive/ }).click();
  await button("Which memories will I save?").focus();
  await expect(page.getByRole("tooltip")).toContainText(
    "Finance also covers Payroll",
  );
  await page.keyboard.press("Escape");
  await page.getByLabel(/Save synchronized copies of shared/).check();
  await button("Save copy choices").click();
  await expect(grantReview).toContainText("South owns the originals");
  await expect(grantReview).toContainText(
    "won’t erase saved copies or earlier backups",
  );
  await button("Start sync").click();
  await expect(
    page.getByText(/Could not confirm the saved copy choices/),
  ).toBeVisible();
  await expect(changes).toContainText("shared");
  withdraw();
  await page
    .locator(".fed-perm-remote")
    .getByRole("button", { name: "Refresh", exact: true })
    .click();
  await expect(
    page.getByText(/new copy choice is no longer offered/),
  ).toBeVisible();
  await expect(button("Save copy choices")).toBeDisabled();
  await button("Discard changes").click();
  await expect(page.getByRole("tab", { name: /What I receive/ })).toBeFocused();
  await page.keyboard.press("ArrowLeft");
  await expect(changes).toContainText("review");
  expect(writes).toEqual([
    "connections/south/permissions",
    "connections/south/sync",
  ]);
});

async function registration(page) {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  const trigger = page.getByRole("button", {
    name: "Connect agent",
    exact: true,
  });
  await trigger.click();
  await page.getByRole("button", { name: /Register a named agent/ }).click();
  const panel = page.getByRole("dialog", { name: "Register a named agent" });
  await expect(panel).toBeFocused();
  await expect(panel.getByRole("button", { name: "Next" })).toBeDisabled();
  await panel.getByLabel("Name", { exact: true }).fill("Tern");
  await panel.getByRole("button", { name: "Next" }).click();
  await expect(panel.locator('[aria-current="step"]')).toBeFocused();
  await expect(panel).toContainText("Pending review");
  await panel.getByText("What does SAGE save?").press("Enter");
  await expect(panel.locator("details[open]")).toContainText("identity and connection material only");
  expect(await panel.locator(".wizard-body").evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
  await panel.getByRole("button", { name: "Next" }).click();
  await panel.getByRole("button", { name: /Download bundle/ }).press("Space");
  await expect(
    panel.getByRole("button", { name: /Download bundle/ }),
  ).toHaveAttribute("aria-pressed", "true");
  return { panel, send, trigger };
}
test("explorer named-agent local setup configures a Claude Code project without a terminal", async ({
  page,
}) => {
  await liveShell(page, (r) => r.fulfill({ json: graph }));
  const id = "d".repeat(64);
  const writes = [];
  await page.route("**/network/agents", (r) => {
    if (r.request().method() !== "POST")
      return r.fulfill({ json: { agents: [] } });
    return r.fulfill({
      status: 201,
      json: {
        agent_id: id,
        agent: { agent_id: id, name: "Tern" },
        approval_required: true,
        claim_token: "local-claim-token",
      },
    });
  });
  await page.route("**/network/redeploy", (r) =>
    r.fulfill({ json: { status: "completed" } }),
  );
  await page.route("**/connect/claude-code", (r) => {
    writes.push(r.request().postDataJSON());
    return r.fulfill({
      json: {
        ok: true,
        provider: "claude-code",
        files: [
          { path: "/example/project/.mcp.json", action: "merged" },
          { path: "/example/project/.claude/settings.json", action: "created" },
        ],
      },
    });
  });

  await page.getByRole("button", { name: "Connect agent", exact: true }).click();
  await page.getByRole("button", { name: /Register a named agent/ }).click();
  const panel = page.getByRole("dialog", { name: "Register a named agent" });
  await panel.getByLabel("Name", { exact: true }).fill("Tern");
  await panel.getByRole("button", { name: "Next" }).click();
  await panel.getByRole("button", { name: "Next" }).click();
  await expect(
    panel.getByRole("button", { name: /Local project/ }),
  ).toHaveAttribute("aria-pressed", "true");
  await panel.getByRole("button", { name: "Create Agent" }).click();
  await expect(panel).toContainText("Agent registered · review required");
  await expect(panel.getByText("Open a terminal")).toHaveCount(0);
  await expect(panel.getByText("sage-gui mcp install")).toHaveCount(0);

  const project = panel.getByLabel("Project folder", { exact: true });
  await expect(
    panel.getByRole("button", { name: "Configure project" }),
  ).toBeDisabled();
  await project.fill("/example/project");
  await panel.getByRole("button", { name: "Configure project" }).click();
  const projectReceipt = panel.locator('.setup-receipt[role="status"]');
  await expect(projectReceipt).toContainText("Project configured");
  await expect(
    panel.getByRole("button", { name: "Project configured" }),
  ).toBeDisabled();
  await expect(projectReceipt).toContainText(
    "/example/project/.mcp.json",
  );
  await expect(projectReceipt).toContainText(
    "Restart Claude Code in this folder. The agent connects as a restricted Member until you approve its policy in Agents.",
  );
  expect(writes).toEqual([
    { path: "/example/project", token: "local-claim-token" },
  ]);
});
test("explorer setup registration cancellation and access withdrawal restore focus without writes", async ({
  page,
}) => {
  const writes = [];
  page.on("request", (r) => {
    if (r.method() === "POST" && r.url().includes("/network/"))
      writes.push(r.url());
  });
  await page.setViewportSize({ width: 390, height: 812 });
  const { panel, send, trigger } = await registration(page);
  expect(
    await panel
      .locator(".wizard-body")
      .evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBe(true);
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
  await trigger.click();
  await page.getByRole("button", { name: /Register a named agent/ }).click();
  await expect(panel).toBeFocused();
  await send("access");
  await expect(panel).toHaveCount(0);
  await expect(trigger).toBeFocused();
  expect(writes).toEqual([]);
});

for (const mode of [
  "denied",
  "lost",
  "mismatch",
  "wrong deployment",
  "completed",
]) {
  test(
    "explorer setup reviews identity and deployment: " + mode,
    async ({ page }) => {
      const { panel, trigger } = await registration(page);
      const id = "a".repeat(64),
        writes = [];
      await page.route("**/network/agents", (r) => {
        if (r.request().method() !== "POST")
          return r.fulfill({ json: { agents: [] } });
        writes.push(r.request().postDataJSON());
        if (mode === "denied")
          return r.fulfill({ status: 403, json: { error: "Forbidden" } });
        if (mode === "lost") return r.abort();
        return r.fulfill({
          status: 201,
          json: {
            agent_id: id,
            agent: {
              agent_id: id,
              name: mode === "mismatch" ? "Other" : "Tern",
            },
            approval_required: true,
          },
        });
      });
      await page.route("**/network/redeploy", (r) => {
        writes.push(r.request().postDataJSON());
        return r.fulfill({
          json:
            mode === "wrong deployment"
              ? {
                  status: "started",
                  operation: "add_agent",
                  agent_id: "b".repeat(64),
                }
              : { status: "completed" },
        });
      });
      await panel.getByRole("button", { name: "Create Agent" }).click();
      if (mode === "completed") {
        await expect(panel).toContainText("Agent registered · review required");
        await expect(panel).toContainText(id);
        await expect(
          panel.getByRole("button", { name: "Review registration" }),
        ).toBeEnabled();
      } else {
        await expect(panel.getByRole("alert")).toContainText(
          mode === "denied"
            ? "operator access"
            : mode === "wrong deployment"
              ? "Deployment could not be confirmed"
              : "Registration could not be confirmed",
        );
        await expect(panel).not.toContainText("Agent registered");
        await expect(
          panel.getByRole("button", { name: "Download Bundle ZIP" }),
        ).toHaveCount(0);
      }
      expect(writes[0]).toEqual({
        name: "Tern",
        avatar: expect.any(String),
        boot_bio: "",
      });
      expect(writes.slice(1)).toEqual(
        ["completed", "wrong deployment"].includes(mode)
          ? [{ operation: "add_agent", agent_id: id }]
          : [],
      );
      if (mode === "completed") {
        await page.route("**/network/access", (r) =>
          r.fulfill({
            json: accessState(waiting("Atlas"), {
              ...waiting(id),
              name: "Tern",
            }),
          }),
        );
        await panel
          .getByRole("button", { name: "Review registration" })
          .click();
        const identity = page.locator("#v23-agent-name-identity");
        await expect(identity).toContainText(id);
        await expect(identity).toBeFocused();
      } else {
        await page.keyboard.press("Escape");
        await expect(trigger).toBeFocused();
      }
    },
  );
}
test("explorer setup checks activity by deliberate identity selection", async ({
  page,
}) => {
  await liveShell(page, (r) => r.fulfill({ json: graph }));
  const requests = [];
  await page.route("**/network/synapses", (r) => r.fulfill({ json: channels }));
  await page.route("**/memory/engrams?**", (r) => {
    requests.push(new URL(r.request().url()).searchParams.get("agent"));
    return r.fulfill({
      json: {
        agent_id: "Mira",
        engrams: [
          {
            ...graph.nodes[1],
            status: "committed",
            content: "Inspection sample",
          },
        ],
      },
    });
  });
  const trigger = page.getByRole("button", {
    name: "Connect agent",
    exact: true,
  });
  await trigger.click();
  await page.getByText("Check agent activity").click();
  const picker = page.getByLabel("Inspect agent", { exact: true });
  await expect(picker).toHaveValue("");
  expect(requests).toEqual([]);
  await picker.selectOption("Mira");
  await expect(page.locator(".mx-channels")).toContainText("Inspection sample");
  expect(requests).toEqual(["Mira"]);
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
});

test("explorer setup ignores stale deployment progress for another identity", async ({
  page,
}) => {
  const { panel } = await registration(page);
  const id = "c".repeat(64);
  const operation = { operation: "add_agent", agent_id: id };
  let polls = 0;
  await page.route("**/network/agents", (r) =>
    r.fulfill({
      status: 201,
      json: {
        agent_id: id,
        agent: { agent_id: id, name: "Tern" },
        approval_required: true,
      },
    }),
  );
  await page.route("**/network/redeploy", (r) =>
    r.fulfill({ status: 202, json: { status: "started", ...operation } }),
  );
  await page.route("**/network/redeploy/status", (r) => {
    polls++;
    if (polls === 1)
      return r.fulfill({ json: { ...operation, status: "running" } });
    if (polls === 2)
      return r.fulfill({
        json: { ...operation, status: "completed", agent_id: "other" },
      });
    return r.fulfill({
      json: { ...operation, status: "failed", error: "Deployment interrupted" },
    });
  });
  await panel.getByRole("button", { name: "Create Agent" }).click();
  await expect(panel).toContainText("Deployment interrupted", {
    timeout: 8000,
  });
  await expect(panel).not.toContainText("Agent registered");
  await expect(
    panel.getByRole("button", { name: "Review registration" }),
  ).toBeDisabled();
  expect(polls).toBe(3);
});
test("explorer setup stops playback and keeps current activity out of historical views", async ({
  page,
}) => {
  await liveShell(page, (r) => r.fulfill({ json: graph }));
  await page.clock.install();
  await openTimeline(page);
  await page.getByRole("button", { name: "Play", exact: true }).click();
  await page
    .getByRole("button", { name: "Connect agent", exact: true })
    .click();
  await expect(page.getByRole("dialog")).toContainText(
    "Return to the latest date",
  );
  await expect(
    page.getByRole("button", { name: "Check agent activity", exact: true }),
  ).toHaveCount(0);
  await page.clock.runFor(2400);
  await page.keyboard.press("Escape");
  await page.clock.runFor(1600);
  await expect(page.getByRole("slider")).toHaveValue("0");
});

async function openActivity(page, read) {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  await page.route("**/network/synapses", (r) => r.fulfill({ json: channels }));
  await page.route("**/memory/engrams?**", (r) =>
    r.fulfill({
      json: {
        agent_id: new URL(r.request().url()).searchParams.get("agent"),
        engrams: [],
      },
    }),
  );
  await page.route("**/network/activity?**", read);
  await page
    .getByRole("button", { name: "Connect agent", exact: true })
    .click();
  await page.getByText("Check agent activity").click();
  const picker = page.getByLabel("Inspect agent", { exact: true });
  await expect(picker).toHaveValue("");
  return { picker, send, panel: page.locator(".mx-contact") };
}
const reading = (observed_at_ms, last_seen_ms, agent_id = "Mira") => ({
  agent_id,
  observed_at_ms,
  last_seen_ms,
});
test("agent activity uses the node clock, not any change in the old timestamp", async ({
  page,
}) => {
  const t = Date.UTC(2026, 0, 1);
  const samples = [
    reading(t, t - 2000),
    reading(t + 2000, t - 500),
    reading(t + 3000, t + 1500),
    reading(t + 4000, t + 1500),
  ];
  const calls = [];
  const { panel, picker } = await openActivity(page, (r) => {
    calls.push([
      r.request().method(),
      new URL(r.request().url()).searchParams.get("agent"),
    ]);
    return r.fulfill({ json: samples.shift() });
  });
  expect(calls).toEqual([]);
  await picker.selectOption("Mira");
  await panel.locator("summary").click();
  await expect(panel.getByText("2025-12-31 23:59:58.000 UTC")).toBeVisible();
  const check = panel.getByRole("button", { name: "Check again", exact: true });
  await check.press("Enter");
  await expect(panel).toContainText("No newer activity recorded");
  await check.press("Enter");
  await expect(panel).toContainText("New activity recorded");
  await expect(panel).toContainText("2026-01-01 00:00:01.500 UTC");
  await panel.getByText("Start over").click();
  await expect(panel).toContainText("2026-01-01 00:00:04.000 UTC");
  await expect(panel).not.toContainText("New activity recorded");
  await expect(check).toBeFocused();
  expect(calls).toEqual(Array(4).fill(["GET", "Mira"]));
});

for (const kind of [
  "denied",
  "wrong ID",
  "backwards",
  "future",
  "lost timestamp",
  "stale sample",
]) {
  test(
    "agent activity discards invalid readings: " + kind,
    async ({ page }) => {
      const t = Date.UTC(2026, 0, 1);
      let calls = 0;
      const { picker, panel } = await openActivity(page, (r) => {
        calls++;
        if (calls === 1) return r.fulfill({ json: reading(t, t - 1000) });
        if (calls === 3) return r.fulfill({ json: reading(t + 3000, null) });
        if (kind === "denied")
          return r.fulfill({ status: 403, json: { error: "denied" } });
        return r.fulfill({
          json: {
            "wrong ID": reading(t + 2000, t + 1000, "Lin"),
            backwards: reading(t + 2000, t - 3000),
            future: reading(t + 2000, t + 5000),
            "lost timestamp": reading(t + 2000, null),
            "stale sample": reading(t, t - 1000),
          }[kind],
        });
      });
      await picker.selectOption("Mira");
      await panel
        .getByRole("button", { name: "Check again", exact: true })
        .click();
      await expect(panel).toContainText("Activity unavailable");
      await expect(panel).not.toContainText("UTC");
      await panel.getByText("Retry activity check").click();
      await expect(panel).toContainText("No activity recorded");
      await expect(panel).not.toContainText("New activity recorded");
    },
  );
}
test("agent activity disposes delayed replies on ID changes and withdrawal", async ({
  page,
}) => {
  const t = Date.UTC(2026, 0, 1);
  let first;
  const { picker, panel, send } = await openActivity(page, (r) => {
    if (!first) {
      first = r;
      return;
    }
    return r.fulfill({ json: reading(t, null, "Atlas") });
  });
  await picker.selectOption("Mira");
  await expect.poll(() => !!first).toBe(true);
  await picker.selectOption("Atlas");
  await expect(panel).toContainText("No activity recorded");
  await first.fulfill({ json: reading(t, t - 1000) });
  await expect(panel).toContainText("No activity recorded");
  await send("access");
  await expect(panel).toHaveCount(0);
});

const enrolled = {
  agent_id: "Mira",
  name: "Reviewer",
  enrollment_active: true,
  needs_approval: false,
  needs_reauthorization: false,
  role: "member",
  profile: "standard",
  home_domain: "mira-lab",
  clearance: 0,
  enrollment_revision: 2,
  role_revision: 1,
  capabilities: 0,
};
const accessState = (...agents) => ({
  ok: true,
  active: true,
  agents,
  groups: [],
});
async function reviewAccess(page, read) {
  const { picker, send } = await openActivity(page, (r) =>
    r.fulfill({
      json: reading(
        1000,
        null,
        new URL(r.request().url()).searchParams.get("agent"),
      ),
    }),
  );
  await page.route("**/network/access", read);
  await picker.selectOption("Mira");
  const box = page.getByRole("region", { name: "Current agent access" });
  const toggle = box.getByRole("button");
  return { picker, send, box, toggle };
}
test("agent access loads on demand and opens the exact local policy despite duplicate names", async ({
  page,
}) => {
  const calls = [];
  const { box, toggle } = await reviewAccess(page, (r) => {
    calls.push(r.request().method());
    return r.fulfill({
      json: accessState(
        { ...enrolled, agent_id: "Atlas", home_domain: "another-domain" },
        enrolled,
      ),
    });
  });
  await expect(toggle).toBeVisible();
  expect(calls).toEqual([]);
  await toggle.press("Enter");
  await expect(box).toContainText("mira-lab");
  for (const text of ["Active enrollment", "Member", "Standard", "Level 0"])
    await expect(box).toContainText(text);
  await expect(box).not.toContainText("another-domain");
  expect(calls).toEqual(["GET"]);
  await box.getByRole("link").click();
  await expect(page).toHaveURL(/#\/access\?.*agent=Mira/);
  await expect(page.locator("#v23-agent-name-identity")).toContainText("Mira");
});
test("agent access rejects stale, ambiguous and unauthorized readings", async ({
  page,
}) => {
  let delayed;
  const { box, toggle, picker, send } = await reviewAccess(page, (r) => {
    delayed = r;
  });
  await toggle.click();
  await expect.poll(() => !!delayed).toBe(true);
  await picker.selectOption("Atlas");
  await expect(toggle).toHaveAttribute("aria-expanded", "false");
  await delayed.fulfill({ json: accessState(enrolled) });
  await expect(box).not.toContainText("mira-lab");
  await picker.selectOption("Mira");
  for (const response of [
    { json: accessState({ ...enrolled, agent_id: "Atlas" }) },
    { json: accessState(enrolled, enrolled) },
    { json: { ...accessState(enrolled), active: false } },
    { json: accessState({ ...enrolled, needs_reauthorization: true }) },
    { status: 403, json: accessState(enrolled) },
  ]) {
    delayed = null;
    await toggle.click();
    await expect.poll(() => !!delayed).toBe(true);
    await delayed.fulfill(response);
    await expect(box).toContainText("Couldn’t verify");
    await expect(box).not.toContainText("mira-lab");
    await toggle.click();
  }
  delayed = null;
  await toggle.click();
  await expect.poll(() => !!delayed).toBe(true);
  await delayed.fulfill({ json: accessState(enrolled) });
  await expect(box).toContainText("mira-lab");
  await send("agent");
  await expect(box).not.toContainText("mira-lab");
  await send("access");
  await expect(box).toHaveCount(0);
});
for (const pending of [true, false]) {
  test(
    "agent access routes " +
      (pending ? "pending enrollment" : "suspended admin") +
      " without displaying old grants",
    async ({ page }) => {
      const { box, toggle } = await reviewAccess(page, (r) =>
        r.fulfill({
          json: accessState({
            ...enrolled,
            role: pending ? "member" : "admin",
            enrollment_active: false,
            needs_approval: true,
            needs_reauthorization: !pending,
          }),
        }),
      );
      await toggle.click();
      await expect(box).toContainText(
        pending ? "Awaiting approval" : "Suspended",
      );
      await expect(box).not.toContainText("mira-lab");
      await expect(box.getByRole("link")).toHaveAttribute(
        "href",
        pending ? "#/network?review=Mira" : /#\/access\?.*agent=Mira/,
      );
    },
  );
}
test("agent access keeps a long home domain and identity readable on a phone", async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 812 });
  const home = "agent-" + "a".repeat(56);
  const { box, toggle } = await reviewAccess(page, (r) =>
    r.fulfill({ json: accessState({ ...enrolled, home_domain: home }) }),
  );
  await toggle.click();
  await expect(box.getByText(home)).toBeVisible();
  await expect(box.locator("code")).toHaveText("Mira");
  expect(await box.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
});

const localGroup = {
  name: "Research",
  group_id: "lab_a",
  members: ["Atlas", "Mira"],
  revision: 3,
  member_authority: "read",
};
function groupState(...groups) {
  return {
    ...accessState(enrolled, { ...enrolled, agent_id: "Atlas" }),
    group_authority_active: true,
    groups,
  };
}
test("agent access links duplicate names by local group ID and revision with the keyboard", async ({
  page,
}) => {
  const data = groupState(
    localGroup,
    {
      ...localGroup,
      group_id: "lab_b",
      revision: 9,
      member_authority: "read_write_modify",
    },
    {
      ...localGroup,
      group_id: "lab_c",
      members: ["Mira"],
      member_authority: "read_write",
    },
    {
      ...localGroup,
      group_id: "remote",
      members: ["Atlas"],
      federated_members: [{ agent_id: "Mira" }],
    },
  );
  const { box, toggle } = await reviewAccess(page, (r) =>
    r.fulfill({ json: data }),
  );
  await toggle.press("Enter");
  const list = box.getByRole("region", { name: "Local access groups" });
  await expect(list.getByRole("listitem")).toHaveCount(3);
  await expect(list).not.toContainText("remote");
  await expect(
    list
      .getByRole("listitem")
      .filter({ hasText: "lab_a" })
      .getByText("Read", { exact: true }),
  ).toBeVisible();
  await expect(list.getByText("No other local members")).toBeVisible();
  await expect(list.getByText("Read + write", { exact: true })).toBeVisible();
  const second = list.getByRole("link", {
    name: /Research.*lab_b.*Revision 9/,
  });
  await page.keyboard.press("Tab");
  await page.keyboard.press("Tab");
  await expect(second).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/#\/access\?tab=groups&item=lab_b&group=lab_b/);
  await expect(
    page
      .getByRole("dialog", { name: "Edit Access Group Research" })
      .getByRole("combobox", { name: "Permissions for members of Research" }),
  ).toHaveValue("read_write_modify");
});
test("agent access separates group rules from restrictions and clears them on withdrawal", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const data = groupState({
    ...localGroup,
    member_authority: "read_write_modify",
    group_id: "a".repeat(64),
  });
  data.agents[0] = {
    ...enrolled,
    profile: "read_only",
    home_domain: undefined,
  };
  const { box, toggle, send } = await reviewAccess(page, (r) =>
    r.fulfill({ json: data }),
  );
  await toggle.click();
  await expect(box).toContainText("Read-only blocks changes");
  await expect(box).toContainText("Read + write + modify");
  expect(await box.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await send("access");
  await expect(box).toHaveCount(0);
});
test("agent access distinguishes missing, disabled, stale and empty group permissions", async ({
  page,
}) => {
  let current;
  const stale = groupState(localGroup);
  stale.agents[1] = {
    ...stale.agents[1],
    enrollment_active: false,
    needs_approval: true,
  };
  const invalid = "Couldn’t verify local groups";
  const { box, toggle } = await reviewAccess(page, (r) =>
    r.fulfill({ json: current }),
  );
  for (const [data, message] of [
    [groupState(), "No local group memberships"],
    [
      { ...groupState(localGroup), group_authority_active: false },
      "aren’t active",
    ],
    [stale, "Membership needs review"],
    [groupState(localGroup, localGroup), invalid],
    [groupState({ ...localGroup, revision: 0 }), invalid],
    [groupState({ ...localGroup, members: null }), invalid],
    [groupState({ ...localGroup, members: ["Mira", "Mira"] }), invalid],
    [groupState({ ...localGroup, member_authority: "other" }), invalid],
    [groupState({ ...localGroup, member_authority: undefined }), invalid],
  ]) {
    current = data;
    await toggle.click();
    const list = box.getByRole("region", { name: "Local access groups" });
    await expect(list).toContainText(message);
    await expect(list.getByText("Read", { exact: true })).toHaveCount(0);
    await toggle.click();
  }
});

const waiting = (agent_id) => ({
  ...enrolled,
  agent_id,
  name: "Scout",
  enrollment_active: false,
  needs_approval: true,
  local_key_available: true,
  capabilities: 30,
  profile: undefined,
  home_domain: undefined,
  enrollment_revision: 0,
  role_revision: 0,
});
async function pendingSetup(page, activated = null) {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  const data = {
    ...accessState(
      waiting("Atlas"),
      waiting("Mira"),
      { ...waiting("OldAdmin"), needs_reauthorization: true, role: "admin" },
      { ...enrolled, agent_id: "Active" },
    ),
    broker: { available: true },
  };
  const writes = [];
  let denied = false;
  await page.route("**/network/access", (r) =>
    r.fulfill({ status: denied ? 403 : 200, json: data }),
  );
  await page.route("**/network/agents", (r) =>
    r.fulfill({ json: { agents: [] } }),
  );
  await page.route(/\/network\/(access\/)?agents\//, (r) => {
    const request = r.request();
    if (request.method() === "GET") return r.fallback();
    writes.push([
      request.method(),
      new URL(request.url()).pathname + new URL(request.url()).search,
    ]);
    data.agents = data.agents.filter((a) => a.agent_id !== "Mira");
    if (activated) data.agents.push(activated);
    return r.fulfill({ json: { ok: true, mode: "approve" } });
  });
  await page
    .getByRole("button", { name: "Connect agent", exact: true })
    .click();
  await page
    .getByRole("button", { name: /Review pending registrations/ })
    .press("Enter");
  const panel = page.getByRole("region", { name: "Pending registrations" });
  const target = panel.getByRole("link", { name: /Mira/ });
  await expect(target).toBeVisible();
  return {
    panel,
    target,
    data,
    writes,
    send,
    deny: () => {
      denied = true;
    },
  };
}
test("opening setup keeps keyboard focus on an immediately selected action", async ({ page }) => {
  await liveShell(page, (r) => r.fulfill({ json: graph }));
  const trigger = page.getByRole("button", { name: "Connect agent", exact: true });
  // Move focus as soon as the action appears, before the dialog's first paint.
  await trigger.evaluate((button) => new Promise((resolve) => {
    const observer = new MutationObserver(() => {
      const choice = document.querySelector('[data-setup="pending"]');
      if (!choice) return;
      observer.disconnect();
      choice.focus();
      requestAnimationFrame(() => requestAnimationFrame(() => resolve()));
    });
    observer.observe(document.body, { childList: true, subtree: true });
    button.click();
  }));
  await expect(page.getByRole("button", { name: /Review pending registrations/ })).toBeFocused();
});

test("pending setup lists exact identities, clears stale data and respects denial", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 820 });
  const { panel, send, data, deny } = await pendingSetup(page);
  await expect(panel.getByRole("link")).toHaveCount(2);
  await expect(panel).not.toContainText("OldAdmin");
  await send("agent");
  await expect(panel.getByRole("link")).toHaveCount(0);
  data.agents = [waiting("a".repeat(64))];
  await panel.getByRole("button").click();
  await expect(panel.getByRole("link")).toBeVisible();
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  deny();
  await panel.getByRole("button").click();
  await expect(panel).toContainText("Couldn’t verify");
  await expect(panel.getByRole("link")).toHaveCount(0);
  await send("access");
  await expect(panel).toHaveCount(0);
});
test("pending setup never substitutes the first registration after the selected ID leaves", async ({
  page,
}) => {
  const { target, data } = await pendingSetup(page);
  data.agents = [waiting("Atlas")];
  await target.press("Enter");
  await expect(
    page.getByText("This registration is no longer pending."),
  ).toBeVisible();
  await expect(page.getByText("Approve & activate")).toHaveCount(0);
});
test("approved registration checks the same ID and drops activity on access change", async ({
  page,
}) => {
  const { target, data, send, writes } = await pendingSetup(page, enrolled);
  const ids = [];
  await page.route("**/network/activity?**", (r) => {
    ids.push(new URL(r.request().url()).searchParams.get("agent"));
    return r.fulfill({
      json: ids.length === 1 ? reading(1000, null) : reading(3000, 2000),
    });
  });
  await target.press("Enter");
  await page.getByRole("button", { name: "Approve & activate" }).press("Enter");
  const panel = page.getByRole("region", { name: "Active registration" });
  await expect(panel.locator('[tabindex="-1"]')).toBeFocused();
  await expect(panel).toContainText("No activity recorded");
  await panel.getByRole("button", { name: "Check again" }).press("Enter");
  await expect(panel).toContainText("New activity recorded");
  expect(ids).toEqual(["Mira", "Mira"]);
  data.agents = data.agents.filter((a) => a.agent_id !== "Mira");
  await send("access");
  await expect(panel).toHaveCount(0);
  await expect(
    page
      .locator(".v23-access-banner")
      .filter({ hasText: "Agent access may have changed" }),
  ).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(
    page.locator(".v23-access-banner").getByRole("button", { name: "Retry" }),
  ).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(
    page.getByText("This registration is no longer pending."),
  ).toBeVisible();
  await expect(panel).toHaveCount(0);
  expect(writes).toHaveLength(1);
  expect(ids).toHaveLength(2);
});

for (const action of ["approve", "reject", "stale"]) {
  test(
    "pending setup reviews only the requested identity: " + action,
    async ({ page }) => {
      const { target, data, writes } = await pendingSetup(page);
      await target.press("Enter");
      await expect(page.locator("#v23-agent-name-identity")).toContainText(
        "Mira",
      );
      if (action === "approve")
        await page.getByRole("button", { name: "Approve & activate" }).click();
      else {
        await page.getByText("Reject registration", { exact: true }).click();
        await expect(page.getByText(/Agent ID: Mira/)).toBeVisible();
        if (action === "stale") data.agents = [waiting("Atlas"), enrolled];
        await page.getByText("Reject & remove", { exact: true }).click();
      }
      if (action === "stale") {
        await expect(page.getByText(/Nothing was submitted/)).toBeVisible();
        expect(writes).toEqual([]);
      } else {
        await expect(
          page.getByText("This registration is no longer pending."),
        ).toBeVisible();
        expect(writes).toEqual([
          action === "approve"
            ? [
                "PUT",
                "/v1/dashboard/network/access/agents/Mira/policy?pending_revision=0",
              ]
            : [
                "DELETE",
                "/v1/dashboard/network/agents/Mira?pending_revision=0",
              ],
        ]);
      }
    },
  );
}

test("pending setup keeps edits until an explicit discard", async ({
  page,
}) => {
  const { target, writes } = await pendingSetup(page);
  await target.press("Enter");
  const home = page.getByPlaceholder("Generated from agent name if blank");
  await home.fill("new-domain");
  const other = page.getByRole("button", { name: /Scout Atlas/ });
  await other.click();
  const prompt = page.getByRole("alertdialog");
  await prompt.getByRole("button", { name: "Cancel" }).click();
  await expect(home).toHaveValue("new-domain");
  await other.click();
  await prompt.getByRole("button", { name: "Discard changes" }).click();
  await expect(page.locator("#v23-agent-name-identity")).toContainText("Atlas");
  await expect(page).toHaveURL(/network\?review=Atlas/);
  await expect(home).not.toHaveValue("new-domain");
  expect(writes).toEqual([]);
});

test("source trail checks off-map task ownership before showing handoff messages and on return", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 820 });
  await open(page);
  const main = {
    id: "3",
    domain: "Design",
    author: "Lin",
    status: "committed",
    content: "[TASK] Decision",
    content_hash: "a".repeat(64),
  };
  const task = {
    ...main,
    id: taskId,
    content: "Review release",
    content_hash: "b".repeat(64),
  };
  const base = { chain_id: "local", sources: [], derivatives: [], signers: [] };
  let revoked = false,
    revokeOnSearch = false,
    wrongCard = false;
  await page.route("**/dashboard/memory/*/lineage", (r) => {
    if (r.request().url().endsWith("/3/lineage"))
      return r.fulfill({ json: { ...base, record: main, sources: [task] } });
    return r.fulfill({
      json: {
        ...base,
        record: task,
        local_task: true,
        chain_id: revoked ? "other" : "local",
      },
    });
  });
  await page.route(`**/tasks/${taskId}/ownership?card=true`, (r) =>
    r.fulfill({
      json: {
        memory_id: taskId,
        domain_tag: task.domain,
        submitting_agent: task.author,
        task_status: "in_progress",
        content: wrongCard ? "Other card" : task.content,
        assignee: "Mira",
        changes: [handoffEvent],
        notices: [],
      },
    }),
  );
  await page.route("**/dashboard/pipeline?**", (r) => {
    if (revokeOnSearch) revoked = true;
    return r.fulfill({
      json: {
        participant: {
          agent_id: "Atlas",
          direction: "conversation",
          peer_id: "Mira",
        },
        items: [
          {
            from_agent: "Atlas",
            to_agent: "Mira",
            pipe_id: "pipe-001",
            payload: "Review accepted " + taskId,
            status: "pending",
          },
        ],
        has_more: false,
      },
    });
  });
  await page.getByText("View source trail").click();
  const d = page.getByRole("dialog");
  const button = (name) => d.getByRole("button", { name, exact: true });
  await expect(d.getByText(task.content)).toBeVisible();
  await expect(button("Task ownership")).toHaveCount(0);
  await d.getByText(task.content).click();
  await button("Task ownership").click();
  await button("Search handoff messages").click();
  await expect(d).toContainText("Atlas ↔ Mira");
  await expect(d.locator("summary")).toHaveCount(1);
  await button("Back to ownership").click();
  await expect(button("Search handoff messages")).toBeFocused();
  await expect(button("Open board card")).toHaveCount(0);
  await button("Back to source trail").click();
  await expect(button("Task ownership")).toBeFocused();
  wrongCard = true;
  await button("Task ownership").click();
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Mira");
  wrongCard = false;
  await button("Try again").click();
  revokeOnSearch = true;
  await button("Search handoff messages").click();
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Review accepted");
  await expect(d).not.toContainText(task.content);
  await button("Back to ownership").click();
  await button("Back to source trail").click();
  await expect(d.getByRole("alert")).toContainText("source trail");
});

test("source trail searches full off-map text and replies, rechecks pages and restores the cited record", async ({
  page,
}) => {
  await open(page);
  const main = {
    id: "3",
    domain: "Design",
    author: "Lin",
    status: "committed",
    content: "Final decision",
    content_hash: "a".repeat(64),
  };
  const source = {
    ...main,
    id: taskId,
    author: "Mira",
    status: "challenged",
    content_hash: "b".repeat(64),
    content: "Full review. ".repeat(45) + pipeId,
  };
  const base = {
    chain_id: "local",
    child_window: 32,
    sources: [],
    derivatives: [],
    signers: [],
  };
  let denied = false,
    reads = 0,
    pages = 0;
  await page.route("**/dashboard/memory/*/lineage", (r) => {
    if (r.request().url().endsWith("/3/lineage"))
      return r.fulfill({
        json: {
          ...base,
          record: main,
          sources: [{ ...source, content: "Brief excerpt" }],
        },
      });
    reads++;
    return denied
      ? r.fulfill({ status: 403 })
      : r.fulfill({ json: { ...base, record: source } });
  });
  await page.route("**/dashboard/pipeline?**", (r) => {
    pages++;
    const params = new URL(r.request().url()).searchParams;
    const older = params.has("cursor") || params.get("status") === "completed";
    return r.fulfill({
      json: older
        ? {
            status: params.get("status"),
            items: [
              {
                pipe_id: "reply-message-id-1",
                status: "completed",
                expires_at: "2026-01-05T00:00:00Z",
                claimed_at: "2026-01-04T08:01:00Z",
                completed_at: "2026-01-04T08:03:00Z",
                payload: "Follow up",
                result: "Review " + taskId,
              },
            ],
            has_more: false,
          }
        : {
            items: [
              {
                pipe_id: pipeId,
                payload: "Original question",
                from_agent: "Linn",
              },
              {
                pipe_id: pipeId + "2",
                payload: "Not a reference " + taskId + "x",
              },
            ],
            next_cursor: "older",
            has_more: true,
          },
    });
  });
  await page.getByText("View source trail").click();
  const d = page.getByRole("dialog");
  await d.getByText("Brief excerpt").click();
  const search = d.getByRole("button", {
    name: "Search messages for this record",
  });
  await search.press("Enter");
  await expect(d.getByText("Challenged source")).toBeVisible();
  await expect(d.locator("summary")).toHaveCount(1);
  await expect(d.getByRole("checkbox")).toHaveCount(0);
  await d.locator("summary").click();
  await expect(d).toContainText("Record mentions message ID");
  await expect(d).not.toContainText("Not a reference");
  await d.getByRole("searchbox").fill("Follow");
  await d.getByText("Search older messages").click();
  await d.locator("summary").click();
  await expect(d).toContainText("Reply mentions memory ID");
  for (const label of ["Delivery deadline ·", "Claimed ·", "Completed ·"])
    await expect(d.locator("details[open]").getByText(label)).toBeVisible();
  await expect(d.getByRole("searchbox")).toHaveValue("Follow");
  expect(reads).toBe(5);
  await page.evaluate(() => window.dispatchEvent(new Event("offline")));
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Follow up");
  await d.getByRole("button", { name: "Try again" }).press("Enter");
  await expect(d.getByRole("searchbox")).toHaveValue("Follow");
  await expect(d.locator("details")).toContainText("Reply mentions memory ID");
  expect(reads).toBe(7);
  await d.getByLabel("Delivery status").selectOption("completed");
  await expect(d.getByLabel("Delivery status")).toBeFocused();
  await expect(d.getByRole("searchbox")).toHaveValue("Follow");
  await expect(d.locator("summary")).toHaveCount(1);
  expect(reads).toBe(9);
  await d.getByText("Back to source trail").click();
  await expect(search).toBeFocused();
  await expect(d.locator(".mx-full-record")).toContainText(pipeId);
  denied = true;
  await search.click();
  await expect(d.getByRole("alert")).toBeVisible();
  expect(pages).toBe(4);
  await d.getByText("Back to source trail").click();
  await expect(d.getByRole("alert")).toContainText("source trail");
  await expect(d).not.toContainText(pipeId);
});
test("source trail searches older cited replies and drops the result if the citation disappears", async ({
  page,
}) => {
  await page.clock.install();
  await open(page, evidenceGraph);
  let linked = true,
    reveals = 0,
    altered = false;
  const sent = "2026-01-01T12:00:00Z";
  await page.route("**/dashboard/memory/*/lineage*", (r) => {
    const reveal = r.request().url().endsWith("?message=1");
    if (reveal) reveals++;
    return r.fulfill({
      json: {
        chain_id: "local",
        record: {
          id: taskId,
          domain: "Design",
          author: "Lin",
          status: "committed",
          content: "The design was accepted.",
          content_hash: "a".repeat(64),
        },
        sources: [],
        derivatives: [],
        signers: [],
        ...(linked && {
          message_citation: {
            message_id: pipeId,
            part: "reply",
            from: "Mira",
            to: "Lin",
            sent_at: sent,
            ...(reveal && {
              text: altered ? "Different response" : "Approved by the team",
            }),
          },
        }),
      },
    });
  });
  await page.route("**/dashboard/pipeline?**", (r) => {
    const older = new URL(r.request().url()).searchParams.has("cursor");
    return r.fulfill({
      json: older
        ? {
            items: [
              {
                pipe_id: pipeId,
                from_agent: "Lin",
                to_agent: "Mira",
                status: "completed",
                completed_at: sent,
                payload: "Ready?",
                result: "Approved by the team",
              },
            ],
            has_more: false,
          }
        : {
            items: [{ pipe_id: "other", payload: "Unrelated" }],
            has_more: true,
            next_cursor: "older",
          },
    });
  });
  await page.getByText("View source trail").click();
  const d = page.locator("dialog.mx-trail");
  await d.getByText("Search messages for this record").click();
  await expect(d.getByText("No matching messages in this view.")).toBeVisible();
  expect(reveals).toBe(0);
  await d.getByRole("searchbox").fill("Approved");
  await d.getByText("Search older messages").click();
  const hit = d
    .locator("summary")
    .filter({ hasText: "Filer cited this reply" });
  await expect(hit).toHaveCount(1);
  expect(reveals).toBe(1);
  await hit.click();
  await expect(d.getByText("Approved by the team")).toBeVisible();
  linked = false;
  await page.clock.fastForward(15500);
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Approved by the team");
  linked = true;
  altered = true;
  await d.getByRole("button", { name: "Try again" }).click();
  await expect.poll(() => reveals).toBe(2);
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Filer cited");
});

test("source trail drops message results when the pinned source changes during search", async ({
  page,
}) => {
  await open(page, evidenceGraph);
  let changed = false;
  await page.route("**/dashboard/memory/*/lineage", (r) =>
    r.fulfill({
      json: {
        chain_id: "local",
        record: {
          id: taskId,
          domain: "Design",
          author: "Lin",
          status: "committed",
          content: "Record",
          content_hash: (changed ? "b" : "a").repeat(64),
        },
        sources: [],
        derivatives: [],
        signers: [],
      },
    }),
  );
  await page.route("**/dashboard/pipeline?**", (r) => {
    changed = true;
    return r.fulfill({
      json: { items: [{ pipe_id: pipeId, payload: "Do not show " + taskId }] },
    });
  });
  await page.getByText("View source trail").click();
  await page.getByText("Search messages for this record").click();
  const d = page.getByRole("dialog");
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Do not show");
  await expect(d.locator("details")).toHaveCount(0);
});

test("access withdrawal during an older source message search removes the entire trail", async ({
  page,
}) => {
  const send = await liveShell(page, (r) => r.fulfill({ json: evidenceGraph }));
  let pending;
  await page.route("**/dashboard/memory/*/lineage", (r) =>
    r.fulfill({
      json: {
        chain_id: "local",
        record: {
          id: taskId,
          domain: "Design",
          author: "Lin",
          status: "committed",
          content: "Verified decision",
          content_hash: "a".repeat(64),
        },
        sources: [],
        derivatives: [],
        signers: [],
      },
    }),
  );
  await page.route("**/dashboard/pipeline?**", (r) => {
    if (new URL(r.request().url()).searchParams.has("cursor")) {
      pending = r;
      return;
    }
    return r.fulfill({
      json: {
        items: [{ pipe_id: pipeId, payload: "Check " + taskId }],
        next_cursor: "next",
        has_more: true,
      },
    });
  });
  await page.getByText("View source trail").click();
  await page.getByText("Search messages for this record").click();
  await page.getByText("Search older messages").click();
  await expect.poll(() => !!pending).toBe(true);
  await send("access");
  await expect(page.locator(".mx-trail")).toHaveCount(0);
  await pending.fulfill({
    json: {
      items: [{ pipe_id: pipeId + "2", payload: "Stale result " + taskId }],
    },
  });
  await expect(page.locator(".mx-list button")).toHaveCount(4);
  await expect(page.locator("body")).not.toContainText("Stale result");
});

test("revealed citation expires in place, cancels a late read on disconnect and requires a fresh reveal", async ({
  page,
}) => {
  await page.clock.install();
  await liveShell(page, (r) => r.fulfill({ json: evidenceGraph }));
  let reads = 0,
    expired = false,
    late;
  await page.route("**/dashboard/memory/*/lineage*", (r) => {
    const reveal = new URL(r.request().url()).searchParams.has("message");
    const held = reveal && ++reads === 2;
    const reply = {
      json: {
        chain_id: "local",
        record: {
          id: taskId,
          domain: "Design",
          author: "Lin",
          status: "committed",
          content: "Cited finding",
          content_hash: "a".repeat(64),
        },
        sources: [],
        derivatives: [],
        signers: [],
        ...(!expired && {
          message_citation: {
            message_id: pipeId,
            part: "request",
            from: "Mira",
            to: "Lin",
            sent_at: "2026-11-01T12:00:00Z",
            ...(reveal && { text: "Evidence under review" }),
          },
        }),
      },
    };
    if (held) {
      late = () => r.fulfill(reply);
      return;
    }
    return r.fulfill(reply);
  });
  await page.getByText("View source trail").click();
  const d = page.locator("dialog.mx-trail");
  const read = d.getByText("Read cited request");
  const refresh = d.getByRole("button", { name: "Refresh", exact: true });
  await read.press("Enter");
  await expect(d.locator("blockquote")).toHaveText("Evidence under review");
  await page.clock.fastForward(15500);
  await expect.poll(() => !!late).toBe(true);
  await page.evaluate(() => window.feed.onerror());
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Evidence under review");
  await expect(d).not.toContainText(pipeId);
  await late();
  await refresh.press("Enter");
  await expect(read).toBeVisible();
  await expect(d.locator("blockquote")).toHaveCount(0);
  await read.press("Enter");
  await expect(d.locator("blockquote")).toHaveText("Evidence under review");
  expired = true;
  await page.clock.fastForward(15500);
  // The fresh read still authorizes the filing, but no longer its citation.
  await expect(d.getByText(/No message citation is visible/)).toBeFocused();
  await expect(d).toContainText("Cited finding");
  await expect(d.locator("blockquote")).toHaveCount(0);
  await expect(d).not.toContainText("Evidence under review");
  await expect(d).not.toContainText(pipeId);
  await refresh.click();
  await expect(d).toContainText("Cited finding");
  await expect(read).toHaveCount(0);
});
test("source trail separates a cited reply from mentions and clears it if direction changes", async ({
  page,
}) => {
  await open(page, evidenceGraph);
  let reads = 0;
  await page.route("**/dashboard/memory/*/lineage*", (r) => {
    const reveal = new URL(r.request().url()).searchParams.has("message");
    if (reveal) reads++;
    return r.fulfill({
      json: {
        chain_id: "local",
        record: {
          id: taskId,
          domain: "Design",
          author: "Lin",
          status: "committed",
          content: "Record without an ID mention",
          content_hash: "a".repeat(64),
        },
        sources: [],
        derivatives: [],
        signers: [],
        message_citation: {
          message_id: pipeId,
          part: "reply",
          from: reads > 1 ? "Other" : "Ari",
          to: "Lin",
          sent_at: "2026-11-01T12:00:00Z",
          ...(reveal
            ? { text: reads > 1 ? "Do not render" : "Review complete." }
            : {}),
        },
      },
    });
  });
  await page.getByText("View source trail").click();
  const d = page.getByRole("dialog");
  const read = d.getByRole("button", { name: "Read cited reply" });
  await expect(read).toBeVisible();
  expect(reads).toBe(0);
  await expect(d).toContainText("Ari");
  await read.click();
  await expect(d.locator("blockquote")).toHaveText("Review complete.");
  await d.getByText("Hide cited reply").click();
  await expect(d).not.toContainText("Review complete.");
  await read.click();
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d).not.toContainText("Do not render");
  await expect(d).not.toContainText("Ari");
});

for (const outcome of [
  "offline",
  "withdrawn",
  "changed reply",
  "changed author",
  "denied",
  "duplicate",
]) {
  test(
    "message citations recheck the filing and clear stale data: " + outcome,
    async ({ page }) => {
      await open(page, evidenceGraph);
      const m = {
        pipe_id: pipeId,
        from_agent: "Rivet",
        to_agent: "Mira",
        payload: "Review this",
        result: "Verified response",
        status: "completed",
        created_at: "2026-11-01T12:00:00Z",
        completed_at: "2026-11-01T13:00:00Z",
      };
      const n = {
        id: "outside-map",
        author: "Rivet",
        domain: "Design",
        status: "challenged",
        content: "Cited finding",
        content_hash: "b".repeat(64),
        created_at: "2026-11-01T14:00:00Z",
      };
      const item = { part: "reply", record: n };
      let reads = 0;
      await page.route("**/dashboard/pipeline?**", (r) =>
        r.fulfill({ json: { items: [m] } }),
      );
      await page.route("**/dashboard/pipeline/*/citations", (r) =>
        r.fulfill({
          json: {
            ...m,
            window: 64,
            chain_id: "local",
            items:
              ++reads > 1
                ? []
                : outcome === "duplicate"
                  ? [item, item]
                  : [item],
          },
        }),
      );
      await page.route("**/dashboard/memory/*/lineage?message=1", (r) =>
        outcome === "denied"
          ? r.fulfill({ status: 403 })
          : r.fulfill({
              json: {
                chain_id: "local",
                record: {
                  ...n,
                  content: "Full cited finding",
                  author: outcome === "changed author" ? "Unknown" : n.author,
                },
                message_citation: {
                  part: "reply",
                  message_id: pipeId,
                  from: "Mira",
                  to: "Rivet",
                  sent_at: m.completed_at,
                  text: outcome === "changed reply" ? "Replaced" : m.result,
                },
              },
            }),
      );
      await page.getByText("Search messages").click();
      const d = page.getByRole("dialog");
      await d.locator("summary").click();
      await d.getByText("Find citing memories").click();
      if (outcome !== "duplicate")
        await d.getByText("Cited the reply · challenged").click();
      if (outcome === "offline") {
        await expect(d).toContainText("Full cited finding");
        await page.evaluate(() => window.dispatchEvent(new Event("offline")));
        await expect(d.getByRole("alert")).toBeVisible();
        await expect(d).not.toContainText("Full cited finding");
        await expect(d).not.toContainText("Verified response");
      } else if (outcome === "withdrawn") {
        await expect(d).toContainText("Full cited finding");
        await d.getByText("Back to citing memories").click();
        await expect(d).toContainText("No visible citations");
        await expect(d).not.toContainText("outside-map");
        expect(reads).toBe(2);
      } else {
        await expect(d.getByRole("alert")).toBeVisible();
        await expect(d).not.toContainText("Verified response");
        await expect(d).not.toContainText("Full cited finding");
      }
      await expect(d).not.toContainText("Cited finding");
    },
  );
}

// Opt-in: run with SAGE_ATLAS_PROFILE=1 on an otherwise idle machine.
// Timing is diagnostic, never a pass/fail threshold on shared CI hosts.
if (process.env.SAGE_ATLAS_PROFILE)
  for (const size of [250, 500]) {
    test.describe("atlas profile " + size, () => {
      test.use({
        viewport: { width: 1440, height: 960 },
        deviceScaleFactor: 2,
      });
      test("camera, flow and playback", async ({ page, browser }) => {
        const scene = denseScene(size);
        await page.addInitScript(() => {
          const raf = window.requestAnimationFrame.bind(window);
          window.samples = [];
          window.requestAnimationFrame = (fn) =>
            raf((t) => {
              const before = window.framesDrawn,
                start = performance.now();
              fn(t);
              if (window.framesDrawn > before)
                window.samples.push([t, performance.now() - start]);
            });
        });
        await open(page, scene);
        const canvas = page.locator("canvas");
        await page.locator(".mx-options-toggle").click();
        await page.getByLabel("Link flow").selectOption("repeat");
        const results = {
          size,
          version: browser.version(),
          canvas: await canvas.evaluate((c) => [c.width, c.height]),
        };
        async function sample(name, action) {
          await page.evaluate(() => (window.samples = []));
          await action();
          const rows = await page.evaluate(() => window.samples);
          expect(rows.length).toBeGreaterThan(3);
          function percentile(list, q) {
            return +list
              .sort((a, b) => a - b)
              [Math.floor(list.length * q)].toFixed(2);
          }
          const cpu = rows.map((r) => r[1]);
          const gaps = rows.slice(1).map((r, i) => r[0] - rows[i][0]);
          results[name] = {
            frames: rows.length,
            p50: percentile(cpu, 0.5),
            p95: percentile(cpu, 0.95),
            gap95: percentile(gaps, 0.95),
            over25: gaps.filter((g) => g > 25).length,
          };
        }
        await page.waitForTimeout(400);
        await sample("flow", () => page.waitForTimeout(1500));
        await sample("focus", async () => {
          await page.locator(".mx-list button.mx-item").nth(1).click();
          await expect(page.locator("aside blockquote")).toHaveText(
            "Finding " + (size - 2),
          );
          await page.waitForTimeout(650);
        });
        await page.getByText("Auto-rotate").click();
        await sample("spin", () => page.waitForTimeout(1500));
        const box = await canvas.boundingBox();
        const x = box.x + box.width / 2,
          y = box.y + box.height / 2;
        await page.mouse.move(x - 110, y);
        await page.mouse.down();
        await sample("drag", () =>
          page.mouse.move(x + 110, y + 35, { steps: 60 }),
        );
        await page.mouse.up();
        await sample("zoom", async () => {
          await page.getByRole("button", { name: "Zoom in" }).click();
          await page.waitForTimeout(900);
        });
        await openTimeline(page);
        const slider = page.getByRole("slider", { name: "Creation time" });
        await slider.evaluate((s) => {
          s.value = String(Number(s.max) - 3);
          s.dispatchEvent(new Event("input", { bubbles: true }));
        });
        await page.getByRole("button", { name: "Play", exact: true }).click();
        await sample("playback", () => page.waitForTimeout(2700));
        await expect.poll(() => slider.inputValue()).toBe(String(size - 2));
        console.log("ATLAS", JSON.stringify(results));
      });
    });
  }

test("center selected memory pauses rotation and preserves zoom and the filtered evidence", async ({
  page,
}) => {
  await page.addInitScript(() => {
    const prototype = CanvasRenderingContext2D.prototype,
      arc = prototype.arc;
    prototype.arc = function (x, y, r, ...rest) {
      if (this.canvas.isConnected && r === 6)
        window.offset = Math.hypot(
          x - this.canvas.clientWidth / 2,
          y - this.canvas.clientHeight / 2,
        );
      return arc.call(this, x, y, r, ...rest);
    };
  });
  await open(page, denseScene(500));
  const center = page.getByRole("button", { name: "Center selected memory" });
  const offset = () => page.evaluate(() => window.offset);
  const search = page.getByLabel("Search loaded memories");
  await search.fill("Finding 498");
  await expect(page.locator("aside blockquote")).toHaveText("Finding 498");
  await page.locator(".mx-options-toggle").click();
  await page.getByLabel("Link flow").selectOption("off");
  await page.getByText("Auto-rotate").click();
  await center.press("Enter");
  await expect(page.getByText("Auto-rotate")).toBeVisible();
  await expect.poll(offset).toBeLessThan(0.01);
  await expect(center).toBeFocused();
  await page.emulateMedia({ reducedMotion: "reduce" });
  const canvas = page.locator("canvas");
  await canvas.press("ArrowRight");
  await expect.poll(offset).toBeGreaterThan(0.1);
  const original = await offset();
  await page.getByRole("button", { name: "Zoom in" }).click();
  await expect.poll(offset).toBeCloseTo(original * 1.2);
  await center.press("Enter");
  await expect.poll(offset).toBeLessThan(0.01);
  await canvas.press("ArrowRight");
  await expect.poll(offset).toBeCloseTo(original * 1.2);
  await expect(search).toHaveValue("Finding 498");
  await expect(page.locator("aside blockquote")).toHaveText("Finding 498");
  await page.setViewportSize({ width: 350, height: 740 });
  await center.click();
  await expect.poll(offset).toBeLessThan(0.01);
  expect(
    await page
      .locator(".mx-controls")
      .evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBe(true);
  await search.fill("missing record");
  await expect(center).toBeDisabled();
});

test("dense brain suspends offscreen and selects the painted memory after rotate, zoom and filtering", async ({
  page,
}) => {
  await page.addInitScript(() => {
    const ctx = CanvasRenderingContext2D.prototype,
      arc = ctx.arc,
      clear = ctx.clearRect;
    ctx.clearRect = function (...args) {
      if (this.canvas.isConnected) window.dots = [];
      return clear.apply(this, args);
    };
    ctx.arc = function (x, y, r, ...rest) {
      if (this.canvas.isConnected && [2.4, 3.8, 4.5, 6].includes(r))
        window.dots.push({ x, y });
      return arc.call(this, x, y, r, ...rest);
    };
  });
  await open(page, denseScene(500));
  const canvas = page.locator("canvas");
  const frames = () => page.evaluate(() => window.framesDrawn);
  const idle = async () => {
    await page.waitForTimeout(140);
    const n = await frames();
    await page.waitForTimeout(180);
    expect(await frames()).toBe(n);
  };
  await canvas.press("ArrowRight");
  await canvas.evaluate((c) => (c.style.transform = "translateX(-300vw)"));
  await idle();
  const hidden = await frames();
  await page.getByRole("button", { name: "Zoom in" }).click();
  await page.waitForTimeout(120);
  expect(await frames()).toBe(hidden);
  await canvas.evaluate((c) => (c.style.transform = ""));
  await page.waitForFunction((n) => window.framesDrawn > n, hidden);
  await page.emulateMedia({ reducedMotion: "reduce" });
  await canvas.press("ArrowLeft");
  await idle();
  const box = await canvas.boundingBox();
  const dot = await page.evaluate(() => ({
    count: window.dots.length,
    ...window.dots[0],
  }));
  expect(dot.count).toBe(500);
  await page.mouse.click(box.x + dot.x, box.y + dot.y);
  await expect(page.locator("aside blockquote")).toHaveText("Finding 498");
  await page.getByLabel("Search loaded memories").fill("Finding 49");
  // "49" also matches 149, 249, 349 and 449. Check the accessible list
  // and canvas agree even though the focused ID did not change.
  await expect(page.locator(".mx-list button.mx-item")).toHaveCount(15);
  await expect.poll(() => page.evaluate(() => window.dots.length)).toBe(15);
  await expect(page.locator("aside blockquote")).toHaveText("Finding 498");
  await idle();
});

test("the same flick coasts the same distance across refresh rates", async ({
  page,
}) => {
  await open(page);
  const turns = await page.evaluate(async () => {
    const { mountAtlas } = await import("/ui/js/memory-atlas.js");
    const canvas = document.createElement("canvas");
    canvas.style.cssText =
      "position:fixed;top:0;left:0;width:200px;height:200px";
    document.body.append(canvas);
    // Drive the real pointer handlers and camera with deterministic frame times.
    canvas.setPointerCapture = () => {};
    const original = requestAnimationFrame;
    let next;
    window.requestAnimationFrame = (cb) => {
      next = cb;
      return 12345;
    };
    function run(hz) {
      next = null;
      const atlas = mountAtlas(canvas, [], () => {});
      atlas.configure({ spin: false, opacity: 0, flow: "off" });
      const send = (name, x, ms) => {
        const event = new PointerEvent(name, {
          pointerId: 1,
          isPrimary: true,
          button: 0,
          clientX: x,
          clientY: 20,
        });
        Object.defineProperty(event, "timeStamp", { value: ms });
        canvas.dispatchEvent(event);
      };
      send("pointerdown", 10, 0);
      send("pointermove", 32, 16);
      send("pointerup", 32, 17);
      const start = performance.now();
      for (let i = 0; i < 3 * hz && next; i++) {
        const frame = next;
        next = null;
        frame(start + (i * 1000) / hz);
      }
      const result = { angle: atlas.camera.yaw, idle: !next };
      atlas.dispose();
      return result;
    }
    try {
      return [run(30), run(60), run(120)];
    } finally {
      window.requestAnimationFrame = original;
      canvas.remove();
    }
  });
  for (const turn of turns) {
    expect(turn.idle).toBe(true);
    expect(turn.angle).toBeGreaterThan(0.7);
    expect(Math.abs(turn.angle - turns[0].angle)).toBeLessThan(0.003);
  }
});

for (const live of [false, true]) {
  test(
    "guided practice isolates sample evidence and " +
      (live ? "explicitly opens setup" : "restores a filtered historical view"),
    async ({ page }) => {
      await page.setViewportSize(
        live ? { width: 350, height: 690 } : { width: 1280, height: 820 },
      );
      await page.emulateMedia({
        reducedMotion: live ? "reduce" : "no-preference",
      });
      await open(
        page,
        live ? { nodes: [], edges: [], continuation_required: true } : graph,
        { missingSurface: live },
      );
      if (!live) {
        await page.getByRole("searchbox").fill("Atlas");
        await openTimeline(page);
        await page.getByRole("slider").fill("0");
      }
      const requests = [];
      await page.route("**/v1/**", (r) => {
        requests.push(r.request().url());
        return r.abort();
      });
      const start = page.getByRole("button", { name: "Quick tour" });
      const d = page.getByRole("dialog");
      const press = (name) => d.getByRole("button", { name }).click();
      const next = async () => {
        await expect(d.getByRole("heading", { level: 2 })).toBeFocused();
        await press("Continue");
      };
      await start.click();
      await press("Practice with sample data");
      await expect(d).toContainText("Practice · Sample data");
      const heading = d.getByRole("heading", { level: 2 });
      const check = async () => {
        await expect(heading).toBeFocused();
        expect(
          await d.evaluate((el) =>
            [el, el.querySelector(".mx-practice-body")].every(
              (n) => n.scrollWidth <= n.clientWidth + 1,
            ),
          ),
        ).toBeTruthy();
      };
      await check();
      await expect(d.getByText("Continue")).toBeDisabled();
      if (!live) await d.locator(".mx-pin").filter({ hasText: "D04" }).click();
      else await press("D04 · Inbox decision");
      await press("Continue");
      await check();
      await press("The decision is correct");
      await expect(d.getByText("Continue")).toBeDisabled();
      await press("The ledger accepted");
      await press("Continue");
      await check();
      await press("View source trail");
      await expect(d).toContainText("All five");
      await press("Continue");
      await check();
      await press("Iris");
      await press("Continue");
      await check();
      const slider = d.getByRole("slider");
      await expect(d).not.toContainText("Mira completes");
      await slider.press("ArrowRight");
      await expect(slider).toHaveValue("4");
      await slider.press("End");
      await expect(d).toContainText("Mira completes T42");
      await press("Continue");
      await check();
      const search = d.getByRole("searchbox");
      await search.fill("no match");
      await expect(d).toContainText("No matches");
      await search.fill("Both Trials");
      await search.press("ArrowLeft");
      await expect(search).toBeFocused();
      await press("M24");
      await press("Continue");
      await check();
      await press("Back");
      await expect(search).toHaveValue("Both Trials");
      await next();
      await press("Find citing memories");
      await expect(d).toContainText("D04 · Cited the request");
      await press("Continue");
      await check();
      await press("On this computer");
      expect(await page.evaluate(() => window.setupRequested)).toBeFalsy();
      if (live) {
        await press("Leave practice and open live setup");
        await page.waitForFunction(() => window.setupRequested);
      } else {
        await press("Finish practice");
        await expect(start).toBeFocused();
        await expect(page.getByRole("searchbox")).toHaveValue("Atlas");
        await expect(page.getByRole("slider")).toHaveValue("0");
        await expect(page.locator("aside blockquote")).toHaveText(
          "First observation",
        );
        expect(await page.evaluate(() => window.setupRequested)).toBeFalsy();
      }
      await expect(d).toHaveCount(0);
      expect(requests).toEqual([]);
    },
  );
}

test("a Quick tour action cannot switch silently to a replacement memory", async ({ page }) => {
  let snapshot = graph;
  const send = await liveShell(page, r => r.fulfill({ json: snapshot }));
  const start = page.getByRole("button", { name: "Quick tour" });
  await start.click();
  const dialog = page.getByRole("dialog");
  await dialog.getByText("Next", { exact: true }).click();
  await expect(dialog.getByText(/Open source trail/)).toBeVisible();
  snapshot = { ...graph, nodes: graph.nodes.slice(0, 3) };
  await send("remember");
  await expect(page.locator("aside blockquote")).toHaveText("Unrelated note");
  await expect(dialog).toHaveCount(0);
  await expect(start).toBeFocused();
});

test("sharing practice survives a live refresh with no search matches", async ({ page }) => {
  let refresh = false;
  const send = await liveShell(page, r => r.fulfill({
    json: refresh ? { ...graph, nodes: graph.nodes.slice(0, 3) } : graph,
  }));
  await page.getByLabel("Search loaded memories").fill("no such record");
  await page.getByRole("button", { name: "Quick tour" }).click();
  const dialog = page.getByRole("dialog");
  await dialog.getByRole("button", { name: "Practice sharing safely" }).click();
  await dialog.getByRole("button", { name: "Iris · Notes" }).click();
  await dialog.getByRole("button", { name: "Continue" }).click();
  const project = dialog.getByRole("checkbox", { name: "Block Sam · Project" });
  await project.check();
  refresh = true;
  await send("remember");
  await expect(page.locator('[data-tour="scope"]')).toContainText("0 of 3 loaded");
  await expect(project).toBeChecked();
});

test("guided sharing practice keeps sample choices offline and explains overlapping access", async ({
  page,
}) => {
  await page.setViewportSize({ width: 350, height: 690 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await open(page, graph);
  await page.getByRole("searchbox").fill("Atlas");
  const requests = [];
  await page.route("**/v1/**", (r) => {
    requests.push(r.request().url());
    return r.abort();
  });
  const start = page.getByRole("button", { name: "Quick tour" });
  const dialog = page.getByRole("dialog");
  const button = (name) => dialog.getByRole("button", { name });
  const box = (name) => dialog.getByRole("checkbox", { name });
  const next = button("Continue");
  async function position() {
    await expect(dialog.getByRole("heading", { level: 2 })).toBeFocused();
    expect(
      await dialog
        .locator(".mx-practice-body")
        .evaluate((body) => body.scrollWidth <= body.clientWidth + 1),
    ).toBe(true);
  }
  await start.press("Enter");
  await button("Practice sharing safely").press("Enter");
  await position();
  const review = button("Iris · Review");
  const notes = button("Iris · Notes");
  const actions = dialog.getByRole("region", { name: "Local topic permissions" });
  const personal = box("Block Sam · Personal");
  const project = box("Block Sam · Project");
  const save = button("Save reader limits");
  await review.press("Enter");
  await expect(actions.locator("strong")).toHaveText(["Not allowed", "Not allowed"]);
  await expect(dialog.getByRole("status")).toContainText("read-only profile");
  await expect(next).toBeDisabled();
  await notes.press("Enter");
  await expect(actions.locator("strong")).toHaveText(["Allowed", "Not allowed"]);
  await next.press("Enter");
  await position();
  await project.press("Space");
  await expect(project).toHaveAccessibleDescription("Saved: No local block · After saving: Blocked");
  await button("Discard edits").press("Enter");
  await expect(project).not.toBeChecked();
  await project.press("Space");
  await save.press("Enter");
  await expect(dialog.getByRole("status")).toBeFocused();
  await expect(dialog.getByRole("status")).toContainText("project agent is blocked");
  await expect(next).toBeDisabled();
  await project.press("Space");
  await personal.press("Space");
  await expect(next).toBeDisabled();
  await save.press("Enter");
  await expect(dialog.getByRole("status")).toContainText("North still needs to share");
  await next.press("Enter");
  await position();
  await button("Back").press("Enter");
  await expect(personal).toBeChecked();
  await expect(personal).toHaveAccessibleDescription("Saved: Blocked");
  await expect(project).not.toBeChecked();
  await expect(save).toBeDisabled();
  await next.press("Enter");
  await box("Read all of Finance").press("Space");
  await box("Read training budget").press("Space");
  await expect(dialog).toContainText("Payroll: Read through Finance");
  await expect(next).toBeDisabled();
  await box("Read all of Finance").press("Space");
  await expect(dialog).toContainText("Payroll: Off");
  await next.press("Enter");
  await position();
  await expect(box("Save here")).toBeDisabled();
  await box("Offer Copy").press("Space");
  await expect(next).toBeDisabled();
  await box("Save here").press("Space");
  await next.press("Enter");
  await position();
  await box("Read").press("Space");
  await expect(dialog).toContainText("Copy offer: Off");
  await next.press("Enter");
  await position();
  await expect(dialog.getByRole("heading", { level: 2 })).toHaveAccessibleDescription(/Training desk owns both topics/);
  const schedule = box("Share the course schedule separately");
  await schedule.press("Space");
  await expect(dialog.getByRole("status")).toContainText("Both topics are still readable");
  await expect(next).toBeDisabled();
  await box("Share both topics through Training desk").press("Space");
  await expect(dialog).toContainText("Course schedule: Off");
  await expect(next).toBeDisabled();
  await schedule.press("Space");
  await expect(dialog).toContainText("Training budget: Off");
  await expect(dialog).toContainText("Course schedule: Read");
  await next.press("Enter");
  await position();
  const choice = box("Save here");
  await expect(choice).toBeChecked();
  await expect(dialog.getByRole("status")).toContainText("automatically");
  await choice.press("Space");
  await expect(choice).toHaveAccessibleDescription("Saved: Save here · After saving: Off");
  await expect(next).toBeDisabled();
  await button("Discard changes").press("Enter");
  await expect(choice).toBeChecked();
  await expect(dialog.getByRole("status")).toBeFocused();
  await choice.press("Space");
  await button("Save copy choices").press("Enter");
  await expect(dialog.getByRole("status")).toBeFocused();
  await expect(dialog).toContainText("Save here: Off");
  await next.press("Enter");
  await position();
  await button("Back").press("Enter");
  await expect(dialog).toContainText("Save here: Off");
  await next.press("Enter");
  await button("Nothing from North").press("Enter");
  await expect(button("Finish practice")).toBeDisabled();
  await button("The copy already saved").press("Enter");
  await expect(dialog).toContainText("earlier backups");
  await button("Finish practice").press("Enter");
  await expect(start).toBeFocused();
  await expect(page.getByRole("searchbox")).toHaveValue("Atlas");
  await start.press("Enter");
  await button("Practice sharing safely").press("Enter");
  await expect(notes).toHaveAttribute("aria-pressed", "false");
  await notes.press("Enter");
  await next.press("Enter");
  await expect(personal).not.toBeChecked();
  await personal.press("Space");
  await save.press("Enter");
  await next.press("Enter");
  await expect(box("Read training budget")).not.toBeChecked();
  await page.keyboard.press("Escape");
  await expect(start).toBeFocused();
  expect(requests).toEqual([]);
});

test("guided practice keyboard exit clears the sample and opens the real setup chooser only by request", async ({
  page,
}) => {
  await liveShell(page, (r) => r.fulfill({ json: graph }));
  const search = page.getByRole("searchbox");
  await search.fill("Atlas");
  await page.locator(".mx-list button").filter({ hasText: "First observation" }).press("Enter");
  const selected = page.locator("aside blockquote");
  await expect(selected).toHaveText("First observation");
  const writes = [];
  page.on("request", (r) => {
    if (r.method() === "POST") writes.push(r.url());
  });
  const start = page.getByRole("button", { name: "Quick tour" });
  const d = page.getByRole("dialog");
  const press = async (name) => d.getByRole("button", { name }).press("Enter");
  async function practice() {
    await start.press("Enter");
    await press("Practice with sample data");
    for (const answer of [
      "D04 · Inbox decision",
      "The ledger accepted",
      "View source trail",
      "Iris",
    ]) {
      await press(answer);
      await press("Continue");
    }
    await d.getByRole("slider").press("End");
    await press("Continue");
  }
  await practice();
  await d.getByRole("searchbox").fill("temporary");
  await page.keyboard.press("Escape");
  await expect(start).toBeFocused();
  await practice();
  await expect(d.getByRole("searchbox")).toHaveValue("");
  await d.getByRole("searchbox").fill("both trials");
  await press("M24");
  await press("Continue");
  await press("Find citing memories");
  await press("Continue");
  await press("Register a named agent");
  await expect(d).toContainText("Review the exact agent ID");
  await expect(d).toContainText("Choose Register a named agent again");
  await press("Leave practice and open live setup");
  await expect(
    page.getByRole("dialog", { name: "Connect an AI tool" }),
  ).toBeFocused();
  await press("Register a named agent");
  await expect(d).toBeFocused();
  await expect(d.getByLabel("Name", { exact: true })).toHaveValue("");
  const next = d.getByRole("button", { name: "Next" });
  await expect(next).toBeDisabled();
  await d.getByLabel("Name", { exact: true }).fill("Studio notes");
  await expect(next).toBeEnabled();
  await press("Next");
  await expect(d).toContainText("Registration does not approve access");
  await expect(d).toContainText("check the exact agent ID");
  await press("Back");
  await expect(d.locator('[aria-current="step"]')).toBeFocused();
  await expect(d.getByLabel("Name", { exact: true })).toHaveValue("Studio notes");
  await press("Cancel");
  await expect(search).toHaveValue("Atlas");
  await expect(selected).toHaveText("First observation");
  await expect(
    page.getByRole("button", { name: "Connect agent", exact: true }),
  ).toBeFocused();
  expect(writes).toEqual([]);
});

const remoteDomain = "Field / A&B";
const byDomain = {
  ...graph,
  domain_counts: {
    Design: 87,
    [remoteDomain]: 18,
    ...Object.fromEntries(
      Array.from({ length: 31 }, (_, i) => ["Older-" + i, 1]),
    ),
  },
  domain_last: {
    [remoteDomain]: "2026-02-04T00:00:00Z",
    Design: "2026-02-03T00:00:00Z",
    hidden: "2026-02-05T00:00:00Z",
  },
  projection: { partial: true },
};
const fieldGraph = {
  ...byDomain,
  nodes: [0, 3].map((i) => ({
    ...graph.nodes[i],
    id: "field-" + i,
    domain: remoteDomain,
    content: "Field study " + i,
  })),
  edges: [],
};

test("map counts separate loaded records, visible evidence and node inventory", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 800 });
  const data = coloredGraph();
  data.total = 90;
  data.domain_counts = { Design: 80, Delivery: 6, Research: 4 };
  data.nodes.forEach((n, i) => (n.corroboration_count = [4, 3, 5, null][i]));
  const deny = await open(page, data);
  const panel = page.locator(".mx-map-summary"),
    summary = panel.locator("summary");
  await expect(summary).toContainText("4 memories");
  await expect(summary).toContainText("3 domains");
  await expect(summary).toContainText("3 links");
  await expect(summary).toContainText("At least 2 backed by 4+ agents");
  await summary.press("Enter");
  await expect(panel).toContainText("90 on this node");
  await expect(panel).toContainText(
    "4 committed records loaded before filters",
  );
  await expect(panel).toContainText("More records may be available");
  await expect(panel).toContainText("unavailable for 1 of 4");
  await page.locator(".mx-list").getByText("Independent review").click();
  await page.getByText("2D links", { exact: true }).click();
  await expect(summary).toContainText("Diagram counts");
  await expect(summary).toContainText("3 memories");
  await expect(summary).toContainText("2 domains");
  await expect(summary).toContainText("3 links");
  await page.locator(".mx-options-toggle").click();
  await page.getByLabel("Map links").selectOption("typed");
  await expect(summary).toContainText("2 memories");
  await expect(summary).toContainText("2 links");
  await expect(summary).toContainText("1 backed by 4+ agents");
  await expect(summary).not.toContainText("At least");
  await page.getByText("3D brain", { exact: true }).click();
  await openTimeline(page);
  await page.getByLabel("Creation time").fill("0");
  await expect(summary).toContainText("1 memory");
  await expect(summary).toContainText("0 links");
  await expect(panel).toContainText("90 on this node");
  await page.getByRole("searchbox").fill("nonexistent");
  await expect(summary).toContainText("0 memories");
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  deny();
  await page.getByText("Refresh", { exact: true }).click();
  await expect(panel).toHaveCount(0);
});
test("map counts reject contradictory totals and distinguish partial or cached inventory", async ({
  page,
}) => {
  await open(page, { ...graph, total: 888, domain_counts: { Design: 4 } });
  const panel = page.locator(".mx-map-summary");
  await panel.locator("summary").click();
  await expect(panel).toContainText("Corroborations unknown");
  await expect(panel).toContainText("Inventory total unavailable");
  await expect(panel).not.toContainText("888");
  await page.route("**/memory/graph?*", (r) =>
    r.fulfill({
      json: {
        ...graph,
        total: 33,
        domain_counts: { Design: 33 },
        projection: { partial: true },
        stale_cache: true,
      },
    }),
  );
  await page.getByText("Refresh", { exact: true }).click();
  await expect(panel).toContainText("Cached inventory · 33 on this node");
  await expect(panel).toContainText("Counts may be incomplete");
});

test("domain browser loads beyond the overview, preserves cutoff and restores fresh filters on Back", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 780 });
  await open(page, byDomain);
  const search = page.getByRole("searchbox");
  await search.fill("Atlas");
  await openTimeline(page);
  await page.getByRole("slider").fill("0");
  const requests = [];
  await page.route("**/memory/graph?**", (r) => {
    const q = new URL(r.request().url()).searchParams;
    requests.push(Object.fromEntries(q));
    return r.fulfill({
      json: q.has("domain")
        ? fieldGraph
        : {
            ...byDomain,
            nodes: graph.nodes.map((n) => ({
              ...n,
              content: n.content + " updated",
            })),
          },
    });
  });
  const trigger = page.getByRole("button", { name: "Browse domains" });
  await trigger.press("Enter");
  const d = page.getByRole("dialog");
  const filter = d.getByRole("searchbox");
  await expect(filter).toBeFocused();
  await expect(d).toContainText("Counts may be incomplete");
  await expect(d).not.toContainText("hidden");
  expect(
    await d.evaluate((el) => el.scrollWidth <= el.clientWidth + 1),
  ).toBeTruthy();
  const first = d.locator(".mx-domain-list button").first();
  await expect(first).toContainText(remoteDomain);
  await expect(first).toContainText("18 on node");
  await expect(first).toContainText("0 loaded");
  await expect(d.locator(".mx-domain-list button")).toHaveCount(30);
  await filter.fill("Older-30");
  await expect(first).toContainText("Older-30");
  await filter.fill("Field");
  await page.keyboard.press("Tab");
  await page.keyboard.press("Enter");
  const back = page.getByRole("button", { name: /Back to overview/ });
  await expect(back).toBeFocused();
  await expect(page.locator(".mx-map-summary")).toContainText(
    "18 in this domain",
  );
  await expect(page.locator("aside blockquote")).toHaveText("Field study 0");
  await expect(page.locator(".mx-list")).not.toContainText("Field study 3");
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect.poll(() => requests.length).toBe(2);
  await back.press("Enter");
  await expect(trigger).toBeFocused();
  await expect(search).toHaveValue("Atlas");
  await expect(page.getByRole("slider")).toHaveValue("0");
  await expect(page.locator("aside blockquote")).toHaveText(
    "First observation updated",
  );
  const args = { limit: "250", status: "committed" };
  expect(requests).toEqual([
    { ...args, domain: remoteDomain },
    { ...args, domain: remoteDomain },
    args,
  ]);
});
test("domain browser omits operator totals when absent and rejects cross-domain results", async ({
  page,
}) => {
  await open(page, { ...graph, domain_last: { withheld: "2026-01-01" } });
  await page.getByText("Browse domains").click();
  const d = page.getByRole("dialog");
  await expect(d).toContainText("Node totals aren’t available");
  await expect(d).not.toContainText("withheld");
  await expect(d).not.toContainText("Check sharing");
  await page.route("**/memory/graph?**", (r) =>
    r.fulfill({ json: fieldGraph }),
  );
  await d.getByText("Design", { exact: true }).click();
  await expect(page.getByRole("alert")).toContainText("Couldn’t load");
  await expect(page.locator(".memory-explorer")).not.toContainText(
    "Field study",
  );
});

test("cached map refreshes domain counts without a second memory event", async ({
  page,
}) => {
  await open(page, { ...byDomain, stale_cache: true });
  await expect(page.getByRole("status")).toContainText("Cached map");
  await page.route("**/memory/graph?*", (route) =>
    route.fulfill({
      json: { ...byDomain, domain_counts: { Design: 88 } },
    }),
  );
  await expect(page.getByRole("status")).not.toContainText("Cached map");
  await page.getByText("Browse domains").click();
  await expect(page.locator(".mx-domain-list")).toContainText("88 on node");
});

test("domain browser separates copy origins, live grants and last-known routes, then drops withdrawn peers", async ({
  page,
}) => {
  await open(page, byDomain);
  let denied = false;
  const checks = [];
  await page.route("**/federation/**", (r) => {
    const path = new URL(r.request().url()).pathname;
    checks.push(path);
    if (denied) return r.fulfill({ status: 403 });
    if (path.endsWith("/connections"))
      return r.fulfill({
        json: {
          connections: ["east", "west", "north", "expired"].map((id) => ({
            status: "active",
            peer_name: "Node " + id,
            remote_chain_id: id,
            expired: id === "expired",
          })),
        },
      });
    if (path.endsWith("/shareable-domains"))
      return r.fulfill({
        json: {
          domains: [
            {
              domain: "Design",
              copy_sources: [{ chain_id: "east", memory_count: 3 }],
            },
          ],
        },
      });
    if (path.endsWith("/east/permissions"))
      return r.fulfill({
        json: {
          remote_chain_id: "east",
          local_paused: true,
          copy_alignment_pending: true,
          local_permissions: [
            { domain: "Design", read: true, write: false, copy: true },
            { domain: "Designer", read: true, write: false, copy: false },
            { domain: "*", read: true, write: false, copy: false },
          ],
          remote_known: true,
          remote_permissions: [
            { domain: "remote-only", read: true },
            { domain: "not-granted" },
          ],
        },
      });
    if (path.endsWith("/north/permissions"))
      return r.fulfill({
        json: {
          remote_chain_id: "wrong-network",
          remote_known: true,
          remote_permissions: [{ domain: "wrong-offer", read: true }],
          local_paused: false,
          copy_alignment_pending: false,
          local_permissions: [
            { domain: "wrong-rule", read: true, write: false, copy: false },
          ],
        },
      });
    if (path.endsWith("/west/permissions")) return r.fulfill({ status: 503 });
    return r.fulfill({
      json: {
        remote_chain_id: path.split("/").at(-2),
        remote_publish_domains: ["earlier"],
        subscribe_domains: ["earlier"],
      },
    });
  });
  await page.getByText("Browse domains").click();
  const d = page.getByRole("dialog");
  expect(checks).toEqual([]);
  await d.getByText("Check sharing").click();
  await expect(d).toContainText("Includes copies from Node east · 3");
  await expect(d).toContainText(
    "Node west · Previous Copy offer, not verified · Save here selected",
  );
  await expect(d).toContainText("Node east · Read");
  await expect(d).not.toContainText("not-granted");
  await expect(d.locator(".mx-domain-list")).not.toContainText("remote-only");
  const outgoing = d.getByRole("region", {
    name: "What you offer other networks",
  });
  await expect(outgoing).toContainText("Network ID · east");
  await expect(outgoing).toContainText("Sharing paused");
  await expect(outgoing).toContainText("Delivery is unconfirmed");
  await expect(outgoing).toContainText("Couldn’t verify outgoing rules");
  await expect(outgoing).not.toContainText("remote-only");
  await expect(d).not.toContainText("wrong-offer");
  await expect(d).not.toContainText("wrong-rule");
  await outgoing.locator("summary").click();
  await expect(outgoing.getByText("Clear Read and save")).toBeVisible();
  await d.getByLabel("Filter domains").fill("Design.payroll");
  await expect(outgoing).toContainText("Includes this topic");
  await expect(outgoing).toContainText("Read and copy offered");
  await expect(outgoing).toContainText("All topics, including future ones");
  await expect(outgoing).not.toContainText("Designer");
  await d.getByLabel("Filter domains").fill("design.payroll");
  await expect(outgoing).toContainText("Design · Check capitalization");
  await expect(outgoing).not.toContainText("Includes this topic");
  await d.getByLabel("Filter domains").fill("remote-only.team");
  await expect(d).toContainText("remote-only · Includes this topic");
  await d.getByLabel("Filter domains").fill("Designs.payroll");
  await expect(outgoing).not.toContainText("Read and copy offered");
  await expect(outgoing).toContainText("All topics, including future ones");
  await d.getByLabel("Filter domains").fill("");
  expect(checks.some((p) => p.includes("expired"))).toBe(false);
  denied = true;
  await d.getByText("Refresh sharing").click();
  await expect(d).toContainText("Shared domains unavailable");
  await expect(d).not.toContainText("Node east");
  await expect(d).not.toContainText("earlier");
  await expect(d).toContainText("87 on node");
  await page.keyboard.press("Escape");
  await expect(
    page.getByRole("button", { name: "Browse domains" }),
  ).toBeFocused();
});
test("domain browser ties same-name networks to their own copies and choices", async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 720 });
  await open(page, byDomain);
  const ids = ["east", "west"];
  let narrow = false;
  await page.route("**/federation/**", (r) => {
    const path = new URL(r.request().url()).pathname;
    const id = path.split("/").at(-2);
    if (path.endsWith("/connections"))
      return r.fulfill({ json: { connections: ids.map(remote_chain_id => ({
        remote_chain_id, peer_name: "Studio", status: "active",
      })) } });
    if (path.endsWith("/shareable-domains"))
      return r.fulfill({ json: { domains: [{ domain: "Design", copy_sources: [
        { chain_id: "east", memory_count: 2 }, { chain_id: "west", memory_count: 5 },
      ] }] } });
    if (path.endsWith("/permissions"))
      return r.fulfill({ json: {
        remote_chain_id: id, remote_known: true,
        remote_permissions: [{ domain: "Design.art", read: true, copy: true }],
      } });
    if (narrow)
      return r.fulfill({ json: { remote_chain_id: id,
        subscribe_domains: id === "west" ? ["Design.art.posters"] : [],
      } });
    // A reply for east must never confirm west’s selection.
    return r.fulfill({ json: { remote_chain_id: "east", subscribe_domains: ["Design"] } });
  });
  await page.getByText("Browse domains").click();
  const d = page.getByRole("dialog");
  await d.getByText("Check sharing").click();
  const local = d.locator(".mx-domain-list");
  await expect(local).toContainText("Includes copies from Studio · 2 · Network ID · east");
  await expect(local).toContainText("Includes copies from Studio · 5 · Network ID · west");
  const incoming = d.getByRole("region", { name: "What other networks offer you" });
  await expect(incoming).toContainText("Copy offered for some topics below this one");
  await expect(incoming).not.toContainText("Copy no longer offered");
  await expect(incoming).toContainText("Studio · Read and copy · Save here selected · Network ID · east");
  await expect(incoming).toContainText("Studio · Read and copy · Save here not verified · Network ID · west");
  narrow = true;
  await d.getByText("Refresh sharing").click();
  await d.getByLabel("Filter domains").fill("Design.art.posters");
  await expect(incoming).toContainText("Save here selected for: Design.art.posters · Network ID · west");
  await expect(incoming).toContainText("Save here not selected · Network ID · east");
  expect(await d.evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
});

test("domain browser opens only the selected network and rejects changed connections", async ({
  page,
}) => {
  await page.clock.install();
  await liveShell(page, (r) => r.fulfill({ json: byDomain }));
  const peer = (id) => ({
    remote_chain_id: id,
    peer_name: "Studio",
    peer_agent_id: id + "-operator",
    local_role: "host",
    status: "active",
  });
  const east = peer("east"),
    west = peer("west");
  let peers = [east, west];
  const writes = [];
  await page.route("**/federation/**", (r) => {
    const path = new URL(r.request().url()).pathname;
    if (r.request().method() !== "GET") writes.push(path);
    if (path.endsWith("/connections"))
      return r.fulfill({
        json: { local_chain_id: "home", connections: peers },
      });
    if (path.endsWith("/permissions"))
      return r.fulfill({
        json: {
          remote_chain_id: path.split("/").at(-2),
          local_permissions: [],
          local_paused: false,
          copy_alignment_pending: false,
          remote_known: true,
          remote_permissions: [],
        },
      });
    return r.fulfill({ json: { domains: [], enabled: true } });
  });
  const browse = page.getByRole("button", { name: "Browse domains" });
  const review = page.getByRole("button", {
    name: "Review sharing with Studio · west",
  });
  const dialog = page.getByRole("dialog", { name: "Federation" });
  for (const next of [
    [west, east],
    [east],
    [east, { ...west, peer_agent_id: "replacement" }],
  ]) {
    peers = [east, west];
    await browse.click();
    await page.getByText("Check sharing").click();
    await expect(review).toBeVisible();
    peers = next;
    await review.press("Enter");
    if (next[0] === west) {
      await expect(
        dialog.getByRole("heading", {
          name: "Review sharing with Studio · west",
        }),
      ).toBeFocused();
      await expect(dialog.locator("#fed-connection-west")).toBeVisible();
      peers = [east, { ...west, peer_agent_id: "replacement" }];
      await page.clock.fastForward(11000);
      await expect(
        dialog.getByText(/connection to west changed/),
      ).toBeFocused();
      await expect(dialog.locator(".fed-permissions-panel")).toHaveCount(0);
      peers = [east, west];
      await page.clock.fastForward(11000);
      await expect(dialog.locator(".fed-permissions-panel")).toHaveCount(0);
    } else {
      await expect(
        dialog.getByText(/connection to west changed/),
      ).toBeFocused();
      await expect(dialog.locator(".fed-permissions-panel")).toHaveCount(0);
    }
    await expect(dialog.locator("#fed-connection-east")).toHaveCount(0);
    await page.keyboard.press("Escape");
    await expect(browse).toBeFocused();
  }
  expect(writes).toEqual([]);
});

test("domain browser withdraws the open inventory and ignores late reads after access changes", async ({
  page,
}) => {
  let restricted = false;
  const send = await liveShell(page, (r) =>
    r.fulfill({ json: restricted ? graph : byDomain }),
  );
  let release;
  const pending = new Promise((resolve) => (release = resolve));
  await page.route("**/federation/connections", async (r) => {
    await pending;
    await r.fulfill({ json: { connections: [] } }).catch(() => {});
  });
  await page.getByText("Browse domains").click();
  await page.getByText("Check sharing").click();
  await expect(page.getByText("Checking sharing…")).toBeVisible();
  restricted = true;
  await send("access");
  await expect(page.getByRole("dialog")).toHaveCount(0);
  release();
  await page.getByText("Browse domains").click();
  await expect(page.getByRole("dialog")).toContainText(
    "Node totals aren’t available",
  );
  await expect(page.getByRole("dialog")).not.toContainText(remoteDomain);
});

test("domain browser keeps scoped library navigation and rechecks the overview after a late refresh", async ({
  page,
}) => {
  await libraryShell(page);
  let release;
  const waiting = new Promise((resolve) => (release = resolve));
  let hold = false;
  let selected;
  await page.route("**/memory/graph?**", async (r) => {
    const q = new URL(r.request().url()).searchParams;
    if (!q.has("domain")) return r.fulfill({ json: byDomain });
    if (hold) await waiting;
    await r.fulfill({ json: fieldGraph }).catch(() => {});
  });
  await page.route("**/memory/list?**", (r) => {
    selected = new URL(r.request().url()).searchParams.get("domain");
    return r.fulfill({ json: { memories: [] } });
  });
  await page.goto("http://explorer.test/ui/#/explore");
  await page.getByRole("searchbox").fill("Atlas");
  await page.getByText("Browse domains").click();
  await page
    .getByRole("dialog")
    .getByText(remoteDomain, { exact: true })
    .click();
  await page.getByText("Search library", { exact: true }).click();
  await expect.poll(() => selected).toBe(remoteDomain);
  await page.getByRole("button", { name: "Back to map", exact: true }).click();
  await expect(page.locator("aside blockquote")).toHaveText("Field study 3");
  hold = true;
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(page.locator('[data-tour="scope"]')).toContainText("Updating");
  await page.getByText("Back to overview").click();
  await expect(page.getByRole("searchbox")).toHaveValue("Atlas");
  release();
  await expect(page.locator("aside blockquote")).toHaveText("Unrelated note");
  await expect(page.locator(".mx-domain-scope")).toHaveCount(0);
});

const displayKey = "sage-explorer-display-v1";
function coloredGraph() {
  const copy = structuredClone(graph);
  copy.nodes[0].domain = "Research";
  copy.nodes[2].domain = "Delivery";
  copy.edges.push({ source: "1", target: "0", type: "refines" });
  return copy;
}
test("panel sizing supports pointer cancellation, keyboard, persistence and responsive reset", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1420, height: 960 });
  const data = denseScene(90);
  data.nodes.forEach((n, i) => (n.domain = "Project " + i));
  await open(page, data);
  const width = page.getByRole("separator", { name: "Memory details width" });
  const height = page.getByRole("separator", { name: "Domain legend height" });
  const details = page.locator("aside");
  const legend = page.getByRole("list", { name: "Visible memories by domain" });
  const size = async (el) => Math.round((await el.boundingBox()).width);
  const defaultWidth = await size(details);
  const selected = await details.locator("blockquote").textContent();
  const canvas = await page.locator(".mx-map canvas").elementHandle();
  const stored = () =>
    page.evaluate((key) => JSON.parse(localStorage.getItem(key)), displayKey);
  async function drag(el, dx, dy, cancel = false) {
    await el.scrollIntoViewIfNeeded();
    const b = await el.boundingBox(),
      x = b.x + b.width / 2,
      y = b.y + b.height / 2;
    await page.mouse.move(x, y);
    await page.mouse.down();
    await page.mouse.move(x + dx, y + dy, { steps: 4 });
    if (cancel) await page.keyboard.press("Escape");
    await page.mouse.up();
  }
  await width.click();
  expect(await size(details)).toBe(640);
  await width.click();
  expect(await size(details)).toBe(defaultWidth);
  await page.locator(".mx-options-toggle").click();
  await page.getByText("Reset display").click();
  await page.locator(".mx-options-toggle").click();
  await drag(width, -72, 0, true);
  expect(await size(details)).toBe(defaultWidth);
  expect(await stored()).toBeNull();
  await drag(width, -72, 0);
  expect(await size(details)).toBe(defaultWidth + 72);
  await width.press("ArrowRight");
  expect(await size(details)).toBe(defaultWidth + 56);
  expect((await stored()).detailsWidth).toBe(defaultWidth + 56);
  await page.locator(".mx-options-toggle").click();
  await page.getByLabel("Memory colors").selectOption("domain");
  await expect(height).toBeVisible();
  await height.press("Space");
  expect((await legend.boundingBox()).height).toBe(480);
  await height.press("Space");
  await height.press("ArrowDown");
  expect((await legend.boundingBox()).height).toBe(160);
  await drag(height, 0, 90);
  expect((await legend.boundingBox()).height).toBe(250);
  expect(await stored()).toMatchObject({
    detailsWidth: defaultWidth + 56,
    legendHeight: 250,
  });
  await page.getByLabel("Search loaded memories").fill("Finding 89");
  await expect(height).toHaveCount(0);
  await page.getByLabel("Search loaded memories").fill("");
  await expect(height).toHaveAttribute("aria-valuenow", "250");
  await expect(details.locator("blockquote")).toHaveText(selected);
  expect(await canvas.evaluate((c) => c.isConnected)).toBe(true);
  await page.reload();
  await expect(width).toHaveAttribute(
    "aria-valuenow",
    String(defaultWidth + 56),
  );
  await expect(height).toHaveAttribute("aria-valuenow", "250");
  await width.press("End");
  expect(await size(details)).toBe(640);
  await page.setViewportSize({ width: 960, height: 600 });
  await expect.poll(() => size(details)).toBeLessThan(540);
  await page.setViewportSize({ width: 350, height: 650 });
  await expect(width).toHaveCount(0);
  await expect(height).toBeVisible();
  await height.press("Home");
  expect((await legend.boundingBox()).height).toBe(80);
  await height.press("Enter");
  expect((await legend.boundingBox()).height).toBe(144);
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(350);
  await page.setViewportSize({ width: 1420, height: 960 });
  await expect(width).toHaveAttribute("aria-valuenow", "640");
  await page.locator(".mx-options-toggle").click();
  await page.getByText("Reset display").click();
  expect(await size(details)).toBe(defaultWidth);
  expect(await stored()).toBeNull();
});

test("domain colors count distinct visible records, restore preferences and reset without losing evidence", async ({
  page,
}) => {
  await open(page, coloredGraph());
  const legend = page.getByRole("list", { name: "Visible memories by domain" });
  const toggle = page.locator(".mx-options-toggle");
  const color = page.getByLabel("Memory colors");
  const linkMode = page.getByLabel("Map links");
  await toggle.click();
  await color.selectOption("domain");
  const design = legend.locator("li").filter({ hasText: "Design" });
  await expect(design.locator("b")).toHaveText("2");
  const swatch = await design
    .locator("i")
    .evaluate((el) => el.style.backgroundColor);
  expect(swatch).toBeTruthy();
  await expect(page.locator("aside .mx-swatch")).toHaveCSS(
    "background-color",
    swatch,
  );
  await expect(legend.locator("li")).toHaveCount(3);
  await page.getByLabel("Brain surface opacity").fill("31");
  await page.getByLabel("Record text").selectOption("large");
  await expect(page.locator("aside blockquote")).toHaveCSS("font-size", "21px");
  await page.getByLabel("Link flow").selectOption("repeat");
  await page.getByText("Auto-rotate").click();
  await page.locator(".mx-list").getByText("Independent review").click();
  await page.getByText("2D links", { exact: true }).click();
  await expect(legend.locator("li")).toHaveCount(2);
  await expect(
    legend.locator("li").filter({ hasText: "Research" }).locator("b"),
  ).toHaveText("1");
  await expect(page.locator(".mx-diagram .mx-swatch")).toHaveCount(4);
  await linkMode.selectOption("typed");
  await expect(design.locator("b")).toHaveText("1");
  await expect(page.locator("aside .mx-item")).toHaveCount(3);
  await page.getByRole("button", { name: /Domains in diagram/ }).press("Enter");
  await expect(legend).toHaveCount(0);
  await page.getByRole("searchbox").fill("Independent");
  const saved = await page.evaluate(
    (key) => JSON.parse(localStorage.getItem(key)),
    displayKey,
  );
  expect(saved).toEqual({
    colors: true,
    backing: false,
    signal: "none",
    flat: true,
    typed: true,
    legend: false,
    opacity: 31,
    text: "large",
    flowOff: false,
  });
  await page.reload();
  await expect(page.getByText("2D links", { exact: true })).toHaveAttribute(
    "aria-pressed",
    "true",
  );
  await expect(
    page.getByRole("button", { name: /Domains in diagram/ }),
  ).toHaveAttribute("aria-expanded", "false");
  await page.getByText("3D brain", { exact: true }).click();
  await toggle.click();
  await expect(page.getByLabel("Link flow")).toHaveValue("once");
  await expect(page.getByText("Auto-rotate")).toHaveAttribute(
    "aria-pressed",
    "false",
  );
  await expect(page.getByLabel("Brain surface opacity")).toHaveValue("31");
  await expect(linkMode).toHaveValue("typed");
  await expect(color).toHaveValue("domain");
  await expect(page.getByRole("searchbox")).toHaveValue("");
  await page.getByText("Reset display").click();
  await expect(color).toHaveValue("uniform");
  await expect(linkMode).toHaveValue("all");
  await expect(page.locator(".mx-map-key")).toContainText("Parent record");
  await expect(page.locator("aside blockquote")).toHaveCSS("font-size", "17px");
  expect(
    await page.evaluate((key) => localStorage.getItem(key), displayKey),
  ).toBeNull();
});

test("domain colors follow access, time and drill-down without keeping withdrawn labels", async ({
  page,
}) => {
  let payload = coloredGraph();
  const send = await liveShell(page, (r) => r.fulfill({ json: payload }));
  const toggle = page.locator(".mx-options-toggle");
  await toggle.click();
  await page.getByLabel("Memory colors").selectOption("domain");
  const key = page.locator(".mx-domain-key");
  const research = key.locator("li").filter({ hasText: "Research" });
  const color = await research
    .locator("i")
    .evaluate((i) => i.style.backgroundColor);
  await toggle.click();
  await openTimeline(page);
  await page.getByLabel("Creation time", { exact: true }).fill("0");
  await expect(key.locator("li")).toHaveCount(1);
  await expect(research.locator("i")).toHaveCSS("background-color", color);
  await page.getByText("Latest", { exact: true }).click();
  await page.route("**/memory/graph?*&domain=Research", (r) =>
    r.fulfill({ json: { ...payload, nodes: [payload.nodes[0]], edges: [] } }),
  );
  await page.getByText("Browse domains").click();
  const row = page
    .getByRole("dialog")
    .getByRole("button", { name: /Research/ });
  await expect(row.locator("i")).toHaveCSS("background-color", color);
  await row.click();
  await expect(key.locator("li")).toHaveCount(1);
  await expect(research.locator("i")).toHaveCSS("background-color", color);
  await page.getByText("Back to overview").click();
  await expect(key.locator("li")).toHaveCount(3);
  payload = { ...payload, nodes: [payload.nodes[0], payload.nodes[1]] };
  await send("access");
  await expect(key.locator("li")).toHaveCount(2);
  await expect(key).not.toContainText("Delivery");
  await expect(research.locator("i")).toHaveCSS("background-color", color);
});
test("domain colors and map controls work without browser storage on a narrow display", async ({
  page,
}) => {
  await page.addInitScript(() =>
    Object.defineProperty(window, "localStorage", {
      get() {
        throw new Error("unavailable");
      },
    }),
  );
  await page.setViewportSize({ width: 350, height: 740 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  const data = coloredGraph();
  data.nodes[0].domain = "very-long-".repeat(15);
  await open(page, data);
  await page.locator(".mx-options-toggle").click();
  await page.getByLabel("Memory colors").selectOption("domain");
  await expect(page.locator(".mx-options")).toContainText("Can’t save");
  await expect(page.locator(".mx-options")).toContainText("Reduce Motion");
  await expect(page.locator(".mx-domain-key")).toContainText(
    data.nodes[0].domain,
  );
  expect(
    await page
      .locator(".mx-domain-key")
      .evaluate((el) => el.scrollWidth <= el.clientWidth + 1),
  ).toBeTruthy();
  await page.getByText("Reset display").press("Enter");
  await expect(page.locator(".mx-domain-key")).toHaveCount(0);
});
test("map preferences reject unsupported values and never start motion from stored data", async ({
  page,
}) => {
  await page.addInitScript(
    (key) =>
      localStorage.setItem(
        key,
        JSON.stringify({
          opacity: 300,
          detailsWidth: 999999,
          legendHeight: "400",
          flat: "yes",
          typed: 1,
          colors: "true",
          flow: "repeat",
          spin: true,
          text: "90px",
          query: "unexpected",
        }),
      ),
    displayKey,
  );
  await open(page);
  await page.locator(".mx-options-toggle").click();
  await expect(page.getByLabel("Memory colors")).toHaveValue("uniform");
  await expect(page.getByLabel("Record text")).toHaveValue("standard");
  await expect(page.getByLabel("Brain surface opacity")).toHaveValue("100");
  await expect(page.getByLabel("Map links")).toHaveValue("all");
  await expect(page.getByLabel("Link flow")).toHaveValue("once");
  await expect(page.getByText("Auto-rotate")).toHaveAttribute(
    "aria-pressed",
    "false",
  );
  await expect(page.getByRole("searchbox")).toHaveValue("");
});

test("record signals distinguish reported scores, backing and current status during playback", async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 780 });
  const data = structuredClone(graph);
  Object.assign(data.nodes[3], { confidence: 0, corroboration_count: 0 });
  Object.assign(data.nodes[1], { confidence: 1.3, corroboration_count: -1 });
  Object.assign(data.nodes[0], { confidence: 0.8275, corroboration_count: 17 });
  const deny = await open(page, data);
  const info = page.locator("aside dl");
  await expect(
    info.locator("dd").getByText("0%", { exact: true }),
  ).toBeVisible();
  await expect(info).toContainText("0 corroborating agents");
  const summary = page.locator(".mx-signals summary");
  await summary.press("Enter");
  await expect(page.locator(".mx-signals p").first()).toBeVisible();
  await openTimeline(page);
  await page.getByRole("slider").fill("0");
  await expect(info).toContainText("82.75%");
  await expect(info).toContainText("17 corroborating agents");
  await expect(page.locator(".mx-signals")).toContainText(
    "status at retrieval",
  );
  await expect(page.locator(".mx-signals")).not.toContainText(
    "Open the source trail",
  );
  await page.getByText("Latest", { exact: true }).click();
  await page.locator(".mx-list").getByText("Independent review").click();
  await expect(
    info.locator("dd").getByText("Unknown", { exact: true }),
  ).toBeVisible();
  await expect(info).toContainText("Corroborations unknown");
  await expect(info).not.toContainText("17 corroborating agents");
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(375);
  deny();
  await page.getByText("Refresh").click();
  await expect(page.getByRole("alert")).toBeVisible();
  await expect(info).toHaveCount(0);
});

test("MRI highlights keep retrieval age and reported confidence distinct in both views", async ({
  page,
}) => {
  const data = structuredClone(graph);
  const now = Date.parse("2026-01-04T09:00:00Z");
  await page.clock.setFixedTime(now);
  data.nodes[0].created_at = "2026-01-05T00:00:00Z";
  data.nodes[1].confidence = 4;
  data.nodes[2].confidence = 0;
  await page.setViewportSize({ width: 375, height: 800 });
  const deny = await open(page, data);
  await page.locator(".mx-options-toggle").click();
  const lens = page.getByLabel("Highlight memories"),
    list = page.locator(".mx-list");
  await lens.press("a");
  await expect(lens).toHaveValue("age");
  await expect(list).toContainText("Age at retrieval: Unknown");
  await expect(list).toContainText("Age at retrieval: Less than a day");
  await expect(page.locator(".mx-signal-key")).toContainText("24 hours");
  await page
    .locator(".mx-list")
    .getByText(/Decision/)
    .click();
  await page.getByText("2D links", { exact: true }).click();
  await expect(page.locator(".mx-hub")).toContainText("Less than a day");
  await expect(page.locator(".mx-diagram button")).toContainText("2 days");
  await lens.selectOption("confidence");
  await expect(page.locator(".mx-diagram button")).toContainText(
    "Reported confidence: Unknown",
  );
  await expect(list).toContainText("Reported confidence: 0%");
  await expect(page.locator(".mx-hub")).toContainText(
    "Reported confidence: 85%",
  );
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(375);
  await page.reload();
  await expect(list).toContainText("Reported confidence: 0%");
  deny();
  await page.getByText("Refresh").click();
  await expect(page.getByRole("alert")).toBeVisible();
  await expect(page.locator(".mx-diagram,.mx-list,canvas")).toHaveCount(0);
});
test("MRI layout eases once without replaying link flow and respects reduced motion", async ({
  page,
}) => {
  await open(page);
  await page.locator(".mx-options-toggle").click();
  await page.getByLabel("Link flow").selectOption("off");
  const lens = page.getByLabel("Highlight memories");
  const count = () => page.evaluate(() => window.framesDrawn);
  const before = await count();
  await lens.selectOption("age");
  await page.waitForFunction((n) => window.framesDrawn > n + 2, before);
  await page.waitForTimeout(550);
  const settled = await count();
  await page.waitForTimeout(180);
  expect(await count()).toBe(settled);
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.waitForTimeout(160);
  const still = await count();
  await lens.selectOption("confidence");
  await page.waitForFunction((n) => window.framesDrawn > n, still);
  await page.waitForTimeout(230);
  expect(await count()).toBe(still + 1);
});
test("corroboration sizing has exact text alternatives across view changes", async ({
  page,
}) => {
  const data = structuredClone(graph);
  data.nodes[1].corroboration_count = 1;
  data.nodes[3].corroboration_count = 5;
  await open(page, data);
  await page.locator(".mx-options-toggle").click();
  const toggle = page.getByRole("button", { name: "Show corroborations" });
  await toggle.press("Space");
  await expect(page.locator(".mx-backing")).toContainText("4+");
  await expect(page.locator(".mx-list")).toContainText(
    "5 corroborating agents",
  );
  await page.getByText("2D links", { exact: true }).click();
  await expect(page.locator(".mx-diagram button")).toContainText(
    "1 corroborating agent",
  );
  await page.reload();
  await expect(page.locator(".mx-hub")).toContainText("5 corroborating agents");
  await page.locator(".mx-options-toggle").click();
  await page.getByText("Reset display").click();
  await expect(toggle).toHaveAttribute("aria-pressed", "false");
  await expect(page.locator(".mx-list")).not.toContainText(
    "corroborating agent",
  );
});

test("challenged library opens read-only evidence from the latest inspector and withdraws it on access change", async ({
  page,
}) => {
  let reads = 0,
    denied = false,
    params;
  const send = await liveShell(page, (r) => {
    reads++;
    return r.fulfill({ json: graph });
  });
  const disputed = {
    ...libraryTask,
    status: "challenged",
    content: "Decision under review",
  };
  await page.route("**/memory/list?**", (r) => {
    params = Object.fromEntries(new URL(r.request().url()).searchParams);
    return denied
      ? r.fulfill({ status: 403 })
      : r.fulfill({ json: { memories: [disputed] } });
  });
  await page.route(`**/memory/${taskId}/lineage`, (r) =>
    r.fulfill({
      json: {
        chain_id: "local",
        record: {
          id: taskId,
          domain: "Design",
          author: "Atlas",
          content: disputed.content,
          status: "challenged",
          content_hash: "b".repeat(64),
        },
        sources: [],
        derivatives: [],
        signers: [],
        child_window: 32,
      },
    }),
  );
  await page.setViewportSize({ width: 390, height: 810 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  await openTimeline(page);
  await page.getByRole("slider").fill("0");
  await page.locator(".mx-signals summary").press("Enter");
  await expect(button("Find challenged memories")).toHaveCount(0);
  await button("Latest").click();
  await page.getByRole("searchbox").fill("Decision");
  await page.getByLabel("Domain", { exact: true }).selectOption("Design");
  await button("Find challenged memories").press("Enter");
  await expect(page.locator(".memory-card")).toContainText(disputed.content);
  expect(params).toMatchObject({
    status: "challenged",
    domain: "Design",
    q: "Decision",
  });
  await button("Inspect details").press("Enter");
  await expect(page.locator(".search-page input[type=checkbox]")).toHaveCount(
    0,
  );
  await expect(page.locator(".memory-card-detail button")).toHaveCount(1);
  await button("View source trail").press("Enter");
  await expect(page.locator(".mx-trail .mx-disputed")).toHaveText("Challenged");
  await page.keyboard.press("Escape");
  await expect(button("View source trail")).toBeFocused();
  await button("View source trail").click();
  await expect(page.locator(".mx-full-record")).toContainText(disputed.content);
  denied = true;
  await send("access");
  await expect(page.locator(".memory-card, .mx-trail")).toHaveCount(0);
  await expect(page.locator(".search-page")).not.toContainText(
    disputed.content,
  );
  await button("Back to map").click();
  await expect(page.getByRole("searchbox")).toHaveValue("Decision");
  await expect(page.getByLabel("Domain", { exact: true })).toHaveValue(
    "Design",
  );
  expect(reads).toBeGreaterThan(1);
});

test("challenged library excludes disputes from bulk selection and rejects mismatched results", async ({
  page,
}) => {
  await libraryShell(page);
  let mismatch = false;
  const disputed = {
    ...libraryTask,
    memory_id: "not-eligible",
    status: "challenged",
    content: "Disputed review",
  };
  await page.route("**/memory/list?**", (r) => {
    const status = new URL(r.request().url()).searchParams.get("status");
    return r.fulfill({
      json: {
        memories:
          status === "active"
            ? [libraryTask, disputed]
            : status === "challenged" && !mismatch
              ? []
              : [libraryTask],
      },
    });
  });
  await page.goto("http://explorer.test/ui/#/explore");
  await page.getByText("Search library", { exact: true }).click();
  const filter = page.getByLabel("Filter by memory lifecycle status");
  await filter.selectOption("active");
  await expect(page.locator(".memory-card")).toHaveCount(2);
  await page
    .getByLabel("Select eligible results, excluding challenged memories")
    .check();
  await expect(page.getByText("1 selected", { exact: true })).toBeVisible();
  await expect(
    page
      .locator(".memory-card")
      .filter({ hasText: disputed.content })
      .locator("input"),
  ).toHaveCount(0);
  await filter.selectOption("challenged");
  await expect(
    page.getByText("No challenged memories match these filters."),
  ).toBeVisible();
  await expect(page.getByText("1 selected", { exact: true })).toHaveCount(0);
  mismatch = true;
  await page.getByLabel("Search memory library").fill("nonmatching");
  await expect(page.locator(".library-count")).toHaveText("Search unavailable");
  await expect(page.locator(".memory-card")).toHaveCount(0);
});

test("standalone library rechecks challenged records after an access event", async ({
  page,
}) => {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  let withdrawn = false;
  await page.route("**/memory/list?**", (r) =>
    r.fulfill({
      json: {
        memories: withdrawn ? [] : [{ ...libraryTask, status: "challenged" }],
      },
    }),
  );
  await page.evaluate(() => (location.hash = "#/search"));
  await page
    .getByLabel("Filter by memory lifecycle status")
    .selectOption("challenged");
  await page
    .getByRole("button", { name: "Inspect details", exact: true })
    .click();
  await expect(page.locator(".memory-card-detail")).toContainText(taskId);
  withdrawn = true;
  await send("access");
  await expect(
    page.getByText("No challenged memories match these filters."),
  ).toBeVisible();
  await expect(page.locator(".memory-card")).toHaveCount(0);
});

test("agent-scoped search deep links replace the filter while Search is already open", async ({
  page,
}) => {
  await libraryShell(page);
  const requestedAgents = [];
  await page.route("**/memory/list?**", (route) => {
    const agent =
      new URL(route.request().url()).searchParams.get("agent") || "";
    requestedAgents.push(agent);
    return route.fulfill({ json: { memories: [] } });
  });
  await page.goto("http://explorer.test/ui/#/search?agent=agent-one");
  const filter = page.getByLabel("Filter memories by agent");
  await expect(filter).toHaveValue("agent-one");
  await expect.poll(() => requestedAgents.at(-1)).toBe("agent-one");
  await page.evaluate(() => {
    location.hash = "#/search?agent=agent-two";
  });
  await expect(filter).toHaveValue("agent-two");
  await expect.poll(() => requestedAgents.at(-1)).toBe("agent-two");
});

test("library explains keyword order with filters collapsed and clears it on a new query", async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 760 });
  await libraryShell(page);
  await page.route("**/memory/list?**", (r) => {
    const q = new URL(r.request().url()).searchParams.get("q");
    return r.fulfill({
      json: {
        memories: [{ ...libraryTask, content: q || "All" }],
        search_order: q === "part" ? "newest" : undefined,
      },
    });
  });
  await page.goto("http://explorer.test/ui/#/search");
  const query = page.getByLabel("Search memory library");
  await query.fill("part");
  const summary = page.locator(".library-summary");
  await expect(summary).toContainText("Newest first");
  await expect(page.getByLabel("Sort memories")).toBeHidden();
  await summary
    .getByRole("button", { name: "How are these matches ordered?" })
    .focus();
  await expect(page.getByRole("tooltip")).toContainText("parts of words");
  await page.keyboard.press("Escape");
  await query.fill("other");
  await expect(page.locator(".memory-card")).toContainText("other");
  await expect(summary).not.toContainText("Newest first");
  await expect(summary).not.toContainText("Best matches first");
});

test("library keeps every filter across ranked pages and resets the cursor for a new author", async ({
  page,
}) => {
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await libraryShell(page);
  await page.route("**/network/agents", (r) =>
    r.fulfill({
      json: {
        agents: ["Atlas", "Mira"].map((name) => ({ name, agent_id: name })),
      },
    }),
  );
  await page.route("**/dashboard/tags", (r) =>
    r.fulfill({ json: { tags: [{ tag: "audit", count: 5 }] } }),
  );
  let params;
  await page.route("**/memory/list?**", (r) => {
    params = Object.fromEntries(new URL(r.request().url()).searchParams);
    const name = params.agent || "Atlas",
      more = params.q && !params.cursor;
    return r.fulfill({
      json: {
        memories: [
          {
            ...libraryTask,
            submitting_agent: name,
            memory_id: name + (more ? "1" : "2"),
            content: name + (more ? " first" : " second"),
          },
        ],
        next_cursor: more ? "ranked-next" : "",
        search_order: params.q ? "relevance" : undefined,
      },
    });
  });
  await page.goto("http://explorer.test/ui/#/explore");
  await page.getByLabel("Domain", { exact: true }).selectOption("Design");
  await page.getByText("Search library", { exact: true }).click();
  const agent = page.getByLabel("Filter memories by agent");
  const sort = page.getByLabel("Sort memories");
  await sort.selectOption("oldest");
  await agent.selectOption("Atlas");
  await page.getByLabel("Filter memories by tag").selectOption("audit");
  await page
    .getByLabel("Filter by when the memory was created")
    .selectOption("7d");
  const query = page.getByLabel("Search memory library");
  await query.fill("blueprint");
  await expect(sort).toBeDisabled();
  await expect(sort).toHaveValue("search");
  await expect(page.locator(".memory-card")).toContainText("Atlas first");
  await expect(page.locator(".library-summary")).toContainText(
    "Best matches first",
  );
  expect(params).toMatchObject({
    agent: "Atlas",
    q: "blueprint",
    tag: "audit",
    domain: "Design",
    status: "committed",
    from: expect.any(String),
  });
  const first = params;
  await page.getByText("Load more matches").press("Enter");
  await expect(page.locator(".memory-card")).toHaveCount(2);
  await expect(page.locator(".library-inspect").nth(1)).toBeFocused();
  await expect(page.locator(".library-count")).toHaveText(
    "2 loaded · No more pages",
  );
  expect(params).toEqual({ ...first, cursor: "ranked-next" });
  await agent.selectOption("Mira");
  await expect(page.locator(".memory-card")).toContainText("Mira first");
  expect(params).toEqual({ ...first, agent: "Mira" });
  await query.fill("");
  await expect(sort).toBeEnabled();
  await expect(page.locator(".library-summary")).not.toContainText(
    "Best matches first",
  );
  await expect(sort).toHaveValue("oldest");
  expect(errors).toEqual([]);
});

test("library on a narrow screen exposes scope, clears filters independently and restores a rewound thread", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 770 });
  await libraryShell(page);
  let last;
  await page.route("**/memory/list?**", (r) => {
    last = Object.fromEntries(new URL(r.request().url()).searchParams);
    return r.fulfill({
      json: { memories: [libraryTask], projection: { partial: true } },
    });
  });
  await page.goto("http://explorer.test/ui/#/explore");
  const button = (name) => page.getByRole("button", { name, exact: true });
  await page.getByLabel("Domain", { exact: true }).selectOption("Design");
  await button("Follow thread").click();
  await openTimeline(page);
  await page.getByRole("slider").fill("0");
  await expect(page.locator("aside blockquote")).toHaveText(
    "First observation",
  );
  await button("Search library").press("Enter");
  const input = page.getByLabel("Search memory library");
  const filters = page.locator(".library-toggle");
  await expect(input).toBeFocused();
  await expect(filters).toHaveAttribute("aria-expanded", "false");
  await expect(page.locator(".library-count")).toHaveText(
    "1 loaded · Partial results",
  );
  await expect(page.locator(".memory-card")).toBeInViewport();
  await button("Clear domain filter: Design").press("Enter");
  await expect(filters).toBeFocused();
  await expect(page.locator(".memory-card")).toBeVisible();
  expect(last).not.toHaveProperty("domain");
  expect(last.status).toBe("committed");
  await filters.press("Space");
  await page
    .getByLabel("Filter by when the memory was created")
    .selectOption("custom");
  await page.getByLabel("Created on or after").fill("2025-03-01");
  await page.getByLabel("Created on or before").fill("2025-05-01");
  await expect(page.locator(".memory-card")).toBeVisible();
  expect(last.from).toBeTruthy();
  expect(last.to).toBeTruthy();
  expect(
    await page
      .locator(".search-page")
      .evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBeTruthy();
  await filters.click();
  await button("Clear created filter: 2025-03-01 – 2025-05-01").click();
  await expect(page.locator(".memory-card")).toBeVisible();
  expect(last).not.toHaveProperty("from");
  expect(last).not.toHaveProperty("to");
  await input.fill("review");
  await button("Clear all filters").press("Enter");
  await expect(input).toBeFocused();
  await expect(input).toHaveValue("");
  await expect(page.locator(".memory-card")).toBeVisible();
  expect(last).toEqual({ limit: "100", sort: "newest", status: "active" });
  await button("Back to map").press("Enter");
  await expect(button("Search library")).toBeFocused();
  await expect(page.getByLabel("Domain", { exact: true })).toHaveValue(
    "Design",
  );
  await expect(page.getByRole("slider")).toHaveValue("0");
  await expect(button("Exit thread")).toBeVisible();
  await expect(page.locator("aside blockquote")).toHaveText(
    "First observation",
  );
});

test("delivery filter never presents an unconfirmed or mixed history page", async ({
  page,
}) => {
  await open(page);
  await page.route("**/dashboard/pipeline?**", (r) => {
    const status = new URL(r.request().url()).searchParams.get("status");
    return r.fulfill({
      json: {
        status: status === "failed" ? undefined : status,
        has_more: false,
        items: [
          {
            pipe_id: "message-1",
            status: status === "failed" ? "failed" : "pending",
            payload: status ? "Unverified result" : "Original message",
          },
        ],
      },
    });
  });
  await page.getByText("Search messages", { exact: true }).click();
  const d = page.locator("dialog.mx-evidence");
  for (const state of ["failed", "completed"]) {
    await d.getByLabel("Delivery status").selectOption(state);
    await expect(d.getByRole("alert")).toBeVisible();
    await expect(d).not.toContainText("Unverified result");
    await d.getByText("Clear delivery filter").click();
    await expect(d.getByLabel("Delivery status")).toBeFocused();
    await expect(d.locator("details")).toContainText("Original message");
  }
});

test("recall defaults preview score boundaries and preserve the draft across node health refresh", async ({
  page,
}) => {
  const { trigger, panel, refresh } = await healthPanel(page);
  let saved = { top_k: 5, min_confidence: 70 },
    writes = [];
  await page.route("**/dashboard/settings/recall", (r) => {
    if (r.request().method() === "GET") return r.fulfill({ json: saved });
    const body = r.request().postDataJSON();
    writes.push(body);
    saved = { top_k: body.top_k, min_confidence: body.min_confidence };
    return r.fulfill({ json: { ...saved, ok: true } });
  });
  await openTimeline(page);
  const time = page.getByRole("slider", { name: "Creation time" });
  await time.fill("1");
  await trigger.click();
  await panel.getByText("Recall defaults", { exact: true }).press("Enter");
  const floor = panel.getByLabel("Minimum confidence");
  const preview = panel.locator(".recall-controls p[aria-live]");
  await expect(preview).toContainText("inferences at 60%");
  await floor.fill("80");
  await expect(preview).not.toContainText("observations");
  await floor.press("ArrowRight");
  await expect(preview).toContainText("observations at 80%");
  await floor.fill("96");
  await expect(preview).toContainText("facts at 95%");
  await floor.fill("60");
  await refresh();
  await expect(preview).toContainText("all meet");
  await panel.getByText("Save recall defaults").press("Enter");
  await expect(panel).toContainText("Saved and verified.");
  expect(writes).toEqual([
    {
      top_k: 5,
      min_confidence: 60,
      expected: { top_k: 5, min_confidence: 70 },
    },
  ]);
  await page.keyboard.press("Escape");
  await expect(time).toHaveValue("1");
});
test("recall defaults require valid reads and never replay uncertain writes", async ({
  page,
}) => {
  const { trigger, panel } = await healthPanel(page);
  let status = 403,
    writes = 0;
  await page.route("**/dashboard/settings/recall", (r) => {
    if (r.request().method() === "POST") {
      writes++;
      if (writes === 1) return r.fulfill({ status: 409 });
      if (writes === 2) return r.abort();
      return r.fulfill({ json: { ok: true, top_k: 9, min_confidence: 70 } });
    }
    return r.fulfill({ status, json: { top_k: 5, min_confidence: 70 } });
  });
  await trigger.click();
  await panel.getByText("Recall defaults", { exact: true }).click();
  const reload = panel.getByText("Reload recall defaults");
  await expect(panel).toContainText("don’t have access");
  status = 200;
  for (const notice of [
    "changed elsewhere",
    "Couldn’t verify",
    "Couldn’t verify",
  ]) {
    await expect(panel.getByLabel("Results per query")).toHaveCount(0);
    await reload.click();
    await panel.getByLabel("Results per query").fill("9");
    await panel.getByText("Save recall defaults").click();
    await expect(panel).toContainText(notice);
    await expect(reload).toBeVisible();
    await expect(panel).not.toContainText("Saved and verified");
  }
  expect(writes).toBe(3);
});

test("memory backup explains shared copies before download and supports keyboard cancellation", async ({ page }) => {
  const { panel } = await cleanupPanel(page);
  let exports = 0;
  await page.route("**/v1/dashboard/export", route => {
    exports++;
    return route.abort();
  });
  await panel.getByText("Open Maintenance").click();
  const tip = page.getByRole("button", { name: "Can I back up memories from another network?" });
  await tip.focus();
  await expect(page.getByRole("tooltip")).toContainText("still owns the original");
  await page.keyboard.press("Escape");
  await expect(page.getByRole("tooltip")).toBeHidden();
  await page.getByText("What happens to shared memories?").focus();
  await page.keyboard.press("Enter");
  await expect(page.getByText(/Once saved, it can stay/)).toBeVisible();
  await expect(page.getByText(/Import leaves the copy/)).toBeVisible();
  const download = page.getByRole("button", { name: "Download memory backup…" });
  await download.focus();
  await page.keyboard.press("Enter");
  const review = page.getByRole("alertdialog");
  await expect(review).toContainText("copies saved through sync");
  await expect(review).toContainText("does not add it to this backup");
  await page.keyboard.press("Escape");
  await expect(review).toBeHidden();
  await expect(download).toBeFocused();
  expect(exports).toBe(0);
});

async function cleanupPanel(page) {
  const { trigger, panel } = await healthPanel(page);
  const config = {
    enabled: false,
    observation_ttl_days: 7,
    session_ttl_days: 2,
    stale_threshold: 0.1,
    cleanup_interval_hours: 24,
    auto_challenge_conflicts: false,
  };
  const state = {
    status: 200,
    config,
    preview: {
      state: "preview",
      complete: true,
      dry_run: true,
      checked: 2051,
      eligible: 601,
      skipped: 10,
      reasons: {
        expired_observations: 590,
        expired_sessions: 10,
        low_confidence: 1,
      },
    },
    requests: [],
  };
  await page.route("**/dashboard/settings/cleanup", (r) =>
    r.fulfill({
      status: state.status,
      json: {
        config,
        authorized: false,
        worker_available: true,
        last_result: state.last || {},
      },
    }),
  );
  await page.route("**/dashboard/cleanup/run", (r) => {
    state.requests.push(r.request().postDataJSON());
    return r.fulfill({ json: state.preview });
  });
  await trigger.click();
  await panel.getByText("Memory cleanup", { exact: true }).press("Enter");
  return {
    panel,
    state,
    scan: panel.getByText("Preview cleanup"),
    result: panel.locator(".cleanup-preview"),
  };
}

test("cleanup preview shows an exclusive breakdown and clears stale or inconsistent totals", async ({
  page,
}) => {
  const { panel, state, scan, result } = await cleanupPanel(page);
  expect(state.requests).toHaveLength(0);
  await scan.press("Enter");
  await expect(result).toContainText("601 eligible out of 2,051 scanned");
  await expect(result).toContainText("below 10% confidence");
  await expect(result.locator("li b")).toHaveText(["590", "10", "1"]);
  await expect(panel.getByText("Clean Synaptic Ledger…")).toHaveCount(0);
  expect(state.requests).toEqual([{ dry_run: true, config: state.config }]);
  state.preview.eligible = 600;
  await scan.click();
  await expect(panel.getByRole("alert")).toContainText("counts disagree");
  await expect(result).toHaveCount(0);
  state.preview.complete = false;
  await scan.click();
  await expect(panel.getByRole("alert")).toContainText("complete preview");
  await expect(result).toHaveCount(0);
  state.preview.complete = true;
  state.preview.eligible = 601;
  await scan.click();
  await expect(result).toBeVisible();
  state.status = 403;
  await expect(panel).toContainText("Only the current local Root");
  await expect(result).toHaveCount(0);
  state.status = 200;
  await panel.getByText("Retry cleanup settings").click();
  await expect(scan).toBeEnabled();
  await expect(result).toHaveCount(0);
});
test("cleanup preview invalidates a changed policy and requires a fresh scan after editing rules", async ({
  page,
}) => {
  const { panel, state, scan, result } = await cleanupPanel(page);
  await scan.click();
  await expect(result).toBeVisible();
  state.config.observation_ttl_days = 9;
  await expect(panel).toContainText("changed elsewhere");
  await expect(result).toHaveCount(0);
  await panel.getByText("Open Maintenance").click();
  const section = page.locator(".cleanup-section");
  const run = section.getByText("Clean Synaptic Ledger…");
  await expect(run).toBeDisabled();
  await section.getByText("Preview cleanup").click();
  await expect(run).toBeEnabled();
  await section.getByText("Cleanup rules").click();
  await section.getByLabel("Observation lifetime (days)").fill("5");
  await expect(run).toBeDisabled();
  await expect(section.locator(".cleanup-preview")).toHaveCount(0);
  await section.getByText("Preview cleanup").click();
  await expect(section.locator(".cleanup-preview")).toContainText("5 days");
  expect(
    state.requests.map((x) => [x.dry_run, x.config.observation_ttl_days]),
  ).toEqual([
    [true, 7],
    [true, 9],
    [true, 5],
  ]);
});

test("cleanup preview cancellation discards late totals and never queues a run", async ({
  page,
}) => {
  const { panel, scan, result, state } = await cleanupPanel(page);
  let release;
  const paused = new Promise((resolve) => {
    release = resolve;
  });
  await page.route(
    "**/dashboard/cleanup/run",
    async (r) => {
      state.requests.push(r.request().postDataJSON());
      await paused;
      await r.fulfill({ json: state.preview }).catch(() => {});
    },
    { times: 1 },
  );
  const start = page.waitForRequest("**/dashboard/cleanup/run");
  await scan.click();
  await start;
  await panel.getByText("Cancel preview").click();
  await expect(panel.getByRole("alert")).toContainText("cancelled");
  release();
  await expect(result).toHaveCount(0);
  state.preview = { ...state.preview, reasons: undefined, eligible: 42 };
  await scan.click();
  await expect(result).toContainText("42 eligible");
  await expect(result).toContainText("only reports totals");
  expect(state.requests.map((x) => x.dry_run)).toEqual([true, true]);
});

test("cleanup review blocks stale confirmation and never replays an uncertain queue request", async ({
  page,
}) => {
  const { state, panel } = await cleanupPanel(page);
  await panel.getByText("Open Maintenance").click();
  const section = page.locator(".cleanup-section");
  const scan = section.getByText("Preview cleanup");
  const run = section.getByText("Clean Synaptic Ledger…");
  const confirm = page.getByRole("button", { name: "Queue cleanup" });
  await scan.click();
  await run.click();
  await expect(
    page.getByRole("button", { name: "Cancel", exact: true }),
  ).toBeFocused();
  state.config.session_ttl_days = 6;
  await expect(section).toContainText("changed elsewhere");
  await confirm.click();
  await expect(run).toBeDisabled();
  expect(state.requests).toHaveLength(1);
  await scan.click();
  await run.click();
  await page.route(
    "**/dashboard/cleanup/run",
    (r) => {
      state.requests.push(r.request().postDataJSON());
      state.last = {
        state: "confirmation_pending",
        automatic: false,
        started_at: "2026-12-13T02:00:00Z",
        confirmation_pending: true,
        rules: { ...state.config, stale_threshold: 0.36 },
      };
      return r.abort();
    },
    { times: 1 },
  );
  await page.keyboard.press("Tab");
  await expect(confirm).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(section.getByRole("alert")).toContainText("Couldn’t confirm");
  const result = section.locator(".cleanup-result");
  await expect(result).toContainText("Manual cleanup · Awaiting confirmation");
  await expect(result).toContainText("36%");
  await expect(scan).toBeDisabled();
  state.last = {
    ...state.last,
    state: "completed",
    confirmation_pending: false,
    checked: 10,
    eligible: 1,
    submitted: 1,
    deprecated: 0,
    challenged: 1,
    unchanged: 0,
    skipped: 0,
  };
  await expect(result).toContainText("1 observed challenged");
  await expect(result).toContainText("may need more votes");
  await expect(run).toBeDisabled();
  expect(state.requests.map((r) => r.dry_run)).toEqual([true, true, false]);
  expect(state.requests.at(-1).expected).toEqual({
    config: state.config,
    started_at: "",
  });
});

test("explorer import reviews conversion totals beyond the sample and rejects inconsistent task counts", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const { panel, upload } = await importPanel(page);
  const restore = {
    facts: 10,
    inferences: 2,
    observations: 3,
    tasks_as_observations: 2,
  };
  const preview = {
    ...importSample,
    total: 15,
    restore,
    previews: Array.from({ length: 10 }, (_, i) => ({
      domain: "review",
      content: "Fact " + i,
    })),
  };
  await page.route("**/dashboard/import/preview", (r) =>
    r.fulfill({ json: preview }),
  );
  await upload();
  const summary = panel.locator(".restore-summary");
  await expect(summary.locator("dd")).toHaveText(["10", "2", "3"]);
  await expect(summary).toContainText("2 tasks become observations");
  await expect(summary).toContainText("ownership and handoffs");
  await expect(panel.getByText("Restore 15 memories")).toBeEnabled();
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await panel.getByText("Choose another file").click();
  restore.tasks_as_observations = 4;
  await upload();
  await expect(panel).toContainText("Couldn’t read a valid preview");
  await expect(panel.getByText("Restore 15 memories")).toHaveCount(0);
});

test("ownership pages preserve exact event searches, reject repeated pages and hide withdrawn history", async ({
  page,
}) => {
  await open(page, evidenceGraph);
  const dialog = page.getByRole("dialog");
  const button = (name) => dialog.getByRole("button", { name, exact: true });
  const boundary = "9007199254740995";
  let denied = false,
    repeat = false;
  const checks = [];
  await page.route("**/tasks/*/ownership*", (r) => {
    const q = new URL(r.request().url()).searchParams;
    if (denied) return r.fulfill({ status: 403 });
    const past = q.get("before_change") === boundary;
    const notices = q.get("before_notice") === "4";
    if (q.has("card")) checks.push(Object.fromEntries(q));
    return r.fulfill({
      json: {
        memory_id: taskId,
        domain_tag: "Design",
        submitting_agent: "Lin",
        assignee: "Mira",
        task_status: "in_progress",
        content: "Full review details",
        changes: [
          past && !repeat
            ? handoffEvent
            : { ...handoffEvent, sequence: boundary, prior_assignee: "" },
        ],
        changes_truncated: !past,
        notices: [
          { agent: notices ? "Atlas" : "Mira", version: notices ? 1 : 4 },
        ],
        truncated: !notices,
      },
    });
  });
  await page.route("**/dashboard/pipeline?**", (r) =>
    r.fulfill({
      json: {
        participant: {
          agent_id: "Atlas",
          direction: "conversation",
          peer_id: "Mira",
        },
        items: [],
        has_more: false,
      },
    }),
  );
  await page.getByText("Task ownership", { exact: true }).click();
  await button("Older changes").press("Enter");
  await expect(
    dialog.getByRole("heading", { name: "Task history" }),
  ).toBeFocused();
  await button("Older notices").click();
  await expect(
    dialog.getByRole("heading", { name: "Assignment notices" }),
  ).toBeFocused();
  await expect(dialog).toContainText("Version 1 · Notice");
  await button("Search handoff messages").click();
  await expect(dialog).toContainText("Atlas ↔ Mira");
  const check = { card: "true", before_change: boundary, before_notice: "4" };
  expect(checks).toEqual([check, check]);
  await button("Back to ownership").click();
  await expect(button("Search handoff messages")).toBeFocused();
  await button("Newer notices").click();
  await expect(dialog).toContainText("Version 4 · Notice");
  await expect(dialog).toContainText("Local event 123");
  repeat = true;
  await button("Refresh records").click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog.locator(".mx-changes")).toHaveCount(0);
  await button("Latest ownership").click();
  await expect(dialog).toContainText(boundary);
  denied = true;
  await button("Older changes").click();
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(dialog).not.toContainText("Mira");
  await expect(dialog).not.toContainText(taskId);
});

test("explorer import separates task labels from new IDs and withholds inconsistent pairs", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const { panel, upload } = await importPanel(page);
  const preview = {
    ...importSample,
    errors: [],
    restore: {
      facts: 0,
      inferences: 0,
      observations: 2,
      tasks_as_observations: 2,
    },
  };
  const links = [
    {
      file_id: "A".repeat(128),
      observation_id: "b".repeat(32),
      content_hash: "f".repeat(64),
    },
    { observation_id: "c".repeat(32) },
  ];
  await page.route("**/dashboard/import/preview", (r) =>
    r.fulfill({ json: preview }),
  );
  await page.route("**/dashboard/import/confirm", (r) =>
    r.fulfill({
      json: {
        progress_id: "batch",
        source: "sage-backup",
        imported: 2,
        skipped: 0,
        errors: [],
        task_restores: links,
        outcomes: {
          local: 0,
          committed: 1,
          proposed: 1,
          other: 0,
          rejected: 0,
          unknown: 0,
        },
      },
    }),
  );
  async function restore() {
    await upload();
    await panel.getByText("Restore 2 memories").click();
    await expect(panel.locator(".mi-receipt")).toContainText("Awaiting a vote");
  }
  await restore();
  const mapping = panel.locator(".mi-task-ids");
  const reads = [];
  await page.route("**/dashboard/memory/*/lineage", (r) => {
    reads.push(r.request().url().split("/").at(-2));
    return r.fulfill({
      json: {
        chain_id: "local",
        sources: [],
        derivatives: [],
        signers: [],
        record: {
          id: links[0].observation_id,
          content_hash:
            reads.length === 1 ? "e".repeat(64) : links[0].content_hash,
          status: "committed",
          domain: "Sales",
          author: "Local",
          content: reads.length === 1 ? "Wrong content" : "Check invoices",
        },
      },
    });
  });
  await mapping.locator("summary").click();
  await expect(mapping.locator("dd")).toHaveText([
    links[0].file_id,
    links[0].observation_id,
    "ID unavailable",
    links[1].observation_id,
  ]);
  const button = mapping.getByRole("button", {
    name: "Check restored memory 1",
  });
  await expect(mapping.getByRole("button")).toHaveCount(1);
  expect(reads).toHaveLength(0);
  await button.press("Enter");
  await expect(mapping).toContainText("Couldn’t verify this memory");
  await expect(mapping).not.toContainText("Wrong content");
  await mapping.getByRole("button", { name: "Check again" }).press("Enter");
  await expect(
    mapping.getByRole("button", { name: "Hide restored memory 1" }),
  ).toBeFocused();
  await expect(mapping).toContainText("Check invoices");
  expect(reads).toEqual([links[0].observation_id, links[0].observation_id]);
  await page.evaluate(() => window.dispatchEvent(new Event("offline")));
  await expect(mapping).not.toContainText("Check invoices");
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await panel.getByText("Choose another file").click();
  links[1].observation_id = links[0].observation_id;
  await restore();
  await expect(mapping).toHaveCount(0);
  await expect(panel).toContainText("Couldn’t verify the task ID list");
});

test("copied task searches only local copy references and rejects conflicting ownership", async ({
  page,
}) => {
  await open(page);
  const main = {
    id: "3",
    domain: "Design",
    author: "Lin",
    status: "committed",
    content: "Final decision",
    content_hash: "a".repeat(64),
  };
  const copy = {
    ...main,
    id: taskId,
    content: "Review launch notes",
    content_hash: "b".repeat(64),
  };
  const remote = "remote-task-0123456789";
  const base = {
    chain_id: "local",
    child_window: 32,
    sources: [],
    derivatives: [],
    signers: [],
  };
  let conflict = false;
  await page.route("**/dashboard/memory/*/lineage", (r) =>
    r.fulfill({
      json: r.request().url().endsWith("/3/lineage")
        ? { ...base, record: main, sources: [copy] }
        : {
            ...base,
            record: copy,
            local_task: conflict,
            copy_origin: {
              chain_id: "source",
              memory_id: remote,
              task_copy: true,
            },
          },
    }),
  );
  await page.route("**/dashboard/pipeline?**", (r) =>
    r.fulfill({
      json: {
        items: [
          { pipe_id: pipeId, payload: "Local review " + taskId },
          { pipe_id: pipeId + "2", payload: "Remote handoff " + remote },
        ],
        has_more: false,
      },
    }),
  );
  const d = page.getByRole("dialog");
  const inspect = async () => {
    await page.getByText("View source trail").click();
    await d.getByText(copy.content).click();
  };
  await inspect();
  await d.getByText("Search local messages for this copy").click();
  await expect(d.locator("summary")).toHaveCount(1);
  await d.locator("summary").click();
  await expect(d).toContainText("Local review");
  await expect(d).not.toContainText("Remote handoff");
  await page.keyboard.press("Escape");
  await expect(d).toHaveCount(0);
  conflict = true;
  await inspect();
  await expect(d.getByRole("alert")).toBeVisible();
  await expect(d.getByText("Task ownership")).toHaveCount(0);
  await expect(d).not.toContainText(remote);
});

test("Explorer federation camera releases late streams, ignores canceled codes and focuses paste on failure", async ({
  page,
}) => {
  const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
  const writes = [];
  await page.route("**/settings/federation", (r) =>
    r.fulfill({ json: { enabled: true } }),
  );
  await page.route("**/dashboard/federation/**", (r) => {
    const path = new URL(r.request().url()).pathname.split("/federation/")[1];
    if (r.request().method() !== "GET") writes.push(path);
    return r.fulfill({
      json:
        {
          connections: { connections: [], local_chain_id: "north" },
          readiness: { ready: true },
          "lan-endpoint": { suggested_endpoint: "https://north.example:9443" },
          "join/routes": {
            state: "ready",
            candidates: [{ kind: "direct", ready: true }],
          },
        }[path] || {},
    });
  });
  await page.evaluate(() => {
    const camera = (window.camera = { pending: [], tracks: [], frames: [] });
    Object.defineProperty(navigator, "mediaDevices", {
      value: {
        getUserMedia: () =>
          new Promise((resolve, reject) => {
            const canvas = document.createElement("canvas");
            const stream = canvas.captureStream();
            camera.tracks.push(stream.getTracks()[0]);
            camera.pending.push({
              allow: () => resolve(stream),
              deny: () => {
                stream.getTracks()[0].stop();
                reject(Error("No camera"));
              },
            });
          }),
      },
    });
    HTMLMediaElement.prototype.play = async () => {
      if (camera.fail) throw Error("Playback failed");
    };
    window.BarcodeDetector = class {
      detect() {
        return new Promise((resolve) => camera.frames.push(resolve));
      }
    };
  });
  const btn = (name) => page.getByRole("button", { name });
  await btn(/^Connect agent$/).click();
  await btn(/Pair independent SAGE networks/).click();
  await btn(/I have a connection code/).click();
  const scan = btn("Scan with camera");
  const paste = page.getByLabel("Paste a federation connection code");
  const back = async () => {
    await page
      .locator(".fed-scan")
      .getByText("Back", { exact: true })
      .press("Enter");
    await expect(scan).toBeFocused();
  };
  const start = async () => {
    await expect(scan).toBeEnabled();
    await scan.press("Enter");
    await expect(btn("Paste it instead")).toBeFocused();
  };
  await start();
  await btn("Cancel scan").press("Enter");
  await expect(scan).toBeFocused();
  await start();
  await page.evaluate(() => {
    camera.pending[1].allow();
    camera.pending[0].allow();
  });
  await page.waitForFunction(() => camera.frames.length === 1);
  await btn("Paste it instead").press("Enter");
  await expect(paste).toBeFocused();
  await back();
  await start();
  await page.evaluate(() => {
    camera.frames[0]([{ rawValue: "cancelled" }]);
    camera.pending[2].deny();
  });
  await expect(paste).toBeFocused();
  await expect(paste).toHaveAccessibleDescription(/Camera unavailable/);
  await back();
  await start();
  await page.evaluate(() => {
    camera.fail = true;
    camera.pending[3].allow();
  });
  await expect(paste).toBeFocused();
  await back();
  await start();
  await page.evaluate(() => {
    camera.fail = false;
    camera.pending[4].allow();
  });
  await page.waitForFunction(() => camera.frames.length === 2);
  await send("access");
  await expect(page.locator(".mx-federation")).toHaveCount(0);
  await page.evaluate(() => camera.frames[1]([{ rawValue: "expired" }]));
  expect(
    await page.evaluate(() => camera.tracks.map((t) => t.readyState)),
  ).toEqual(["ended", "ended", "ended", "ended", "ended"]);
  expect(writes).toEqual([]);
});

for (const state of ["collapsed", "hidden again", "reading", "denied"]) {
  test(
    "source trail rechecks cited message access: " + state,
    async ({ page }) => {
      await page.clock.install();
      await open(page, evidenceGraph);
      let phase = "available";
      const reads = [];
      await page.route("**/dashboard/memory/*/lineage*", (r) => {
        const reveal = new URL(r.request().url()).searchParams.has("message");
        reads.push(reveal);
        if (phase === "denied") return r.fulfill({ status: 403 });
        const available = phase === "available";
        return r.fulfill({
          json: {
            chain_id: "local",
            record: {
              id: taskId,
              domain: "Design",
              author: "Lin",
              status: "committed",
              content:
                phase === "replaced" ? "Changed source" : "Shipment report",
              content_hash: (phase === "replaced" ? "b" : "a").repeat(64),
            },
            sources: [],
            derivatives: [],
            signers: available ? ["Earlier signer"] : [],
            ...(available
              ? {
                  message_citation: {
                    message_id: pipeId,
                    part: "request",
                    from: "Earlier sender",
                    to: "Lin",
                    sent_at: "2026-11-01T12:00:00Z",
                    ...(reveal ? { text: "Private note" } : {}),
                  },
                }
              : {}),
          },
        });
      });
      await page.getByText("View source trail").click();
      const d = page.getByRole("dialog");
      const read = d.getByRole("button", { name: "Read cited request" });
      await read.focus();
      if (state === "reading" || state === "hidden again") {
        await read.press("Enter");
        await expect(d.locator("blockquote")).toHaveText("Private note");
        if (state === "hidden again")
          await d.getByText("Hide cited request").press("Enter");
      }
      phase = state === "denied" ? "denied" : "absent";
      await page.clock.fastForward(15500);
      if (state === "denied") {
        await expect(d.getByRole("alert")).toContainText("Couldn’t recheck");
        await expect(d).not.toContainText("Shipment report");
        phase = "replaced";
        await d.getByText("Refresh", { exact: true }).click();
        await expect(d.getByRole("alert")).toContainText("Couldn’t verify");
        await expect(d).not.toContainText("Changed source");
      } else {
        await expect(
          d.getByText(/No message citation is visible/),
        ).toBeFocused();
        await expect(d).toContainText("Shipment report");
        await expect(d.getByRole("alert")).toHaveCount(0);
      }
      for (const stale of [
        "Private note",
        "Earlier sender",
        "Earlier signer",
        pipeId,
      ])
        await expect(d).not.toContainText(stale);
      expect(reads.filter(Boolean)).toHaveLength(
        state === "reading" ? 2 : state === "hidden again" ? 1 : 0,
      );
    },
  );
}

async function trainingNetwork(page, ownerReview) {
  const peer = {
    remote_chain_id: "west",
    peer_agent_id: "operator",
    peer_name: "Studio",
    local_role: "host",
    expired: false,
    sharing_paused: false,
    status: "active",
  };
  const writes = [];
  await page.route("**/federation/**", (r) => {
    const path = new URL(r.request().url()).pathname;
    if (r.request().method() !== "GET") {
      writes.push(path);
      if (ownerReview && path.endsWith("/agent-exports"))
        return ownerReview.save(r);
    }
    if (path.endsWith("/connections"))
      return r.fulfill({
        json: { local_chain_id: "local", connections: [peer] },
      });
    if (path.endsWith("/permissions"))
      return r.fulfill({
        json: {
          remote_chain_id: "west",
          ...(ownerReview && ownerReview.read(r.request().headers())),
          local_legacy: false,
          local_paused: false,
          copy_alignment_pending: false,
          local_permissions: [
            { domain: "finance", read: true, write: false, copy: false },
          ],
          remote_known: true,
          remote_permissions: [],
        },
      });
    return r.fulfill({
      json: {
        enabled: true,
        domains: ["finance", "finance.training", "finance.payroll"].map(
          (domain) => ({ domain, can_share: true }),
        ),
      },
    });
  });
  return { peer, writes };
}

test("copied memory reviews incoming choices only for a verified origin", async ({ page }) => {
  await liveShell(page, r => r.fulfill({ json: evidenceGraph }));
  const record = await mapFiling(page);
  const { writes, peer } = await trainingNetwork(page);
  let original = "first";
  await page.route("**/dashboard/memory/*/lineage*", r => r.fulfill({ json: {
    record, chain_id: "local", sources: [], derivatives: [], signers: [],
    copy_origin: { chain_id: "west", memory_id: original },
  } }));
  await page.route("**/connections/west/sync", r => {
    if (r.request().method() !== "GET") writes.push(r.request().method());
    return r.fulfill({ json: {
      remote_chain_id: "west", subscription_version: "saved",
      subscribe_domains: [...Array.from({ length: 90 }, (_, i) => "a" + i), record.domain],
    } });
  });
  await page.getByText("View source trail").click();
  const check = page.getByRole("button", { name: "Review incoming copies" });
  const editor = page.getByRole("dialog", { name: "Federation" });
  peer.status = "revoked";
  await check.press("Enter");
  await expect(page.getByRole("region", { name: "Copy origin" })).toContainText("Couldn’t verify an active connection");
  await expect(editor).toHaveCount(0);
  peer.status = "active";
  await check.press("Enter");
  await expect(editor.getByRole("tab", { name: /What I receive/ })).toHaveAttribute("aria-selected", "true");
  await expect(editor.getByLabel("Exact topic name")).toHaveValue(record.domain);
  await expect(editor.getByLabel("Save synchronized copies of " + record.domain + " on this computer")).toBeChecked();
  await editor.getByText("Return to source trail").click();
  await expect(check).toBeFocused();
  original = "replacement";
  await check.press("Enter");
  await expect(page.locator(".mx-trail").getByRole("alert")).toContainText("source trail changed");
  await expect(editor).toHaveCount(0);
  await expect(page.getByRole("region", { name: "Copy origin" })).toHaveCount(0);
  expect(writes).toEqual([]);
});

test("owner review checks the whole rule again before stopping only that agent", async ({ page }) => {
  await liveShell(page, (r) => r.fulfill({ json: evidenceGraph }));
  const filing = await mapFiling(page);
  const owner = "b".repeat(64);
  const topics = [filing.domain, "Payroll"];
  let active = true;
  const { writes } = await trainingNetwork(page, {
    read(headers) {
      expect(headers["x-sage-local-topic"]).toBe(encodeURIComponent(filing.domain));
      const selected = headers["x-sage-review-owner"];
      if (selected) expect(selected).toBe(owner);
      return {
        sharing_version: "current",
        local_agent_review: {
          topic: filing.domain,
          operator: "operator",
          rule: active ? { owner_agent_id: owner, owner_name: "Desk", max_classification: 2, revision: 7 } : null,
          ...(selected && { owned_topics: topics, exclusions: ["Payroll.private"] }),
        },
      };
    },
    save(route) {
      expect(route.request().method()).toBe("PUT");
      expect(route.request().postDataJSON()).toEqual({
        agent_id: owner, state: "paused", expected_revision: 7,
        max_classification: 2, domain_exclusions: ["Payroll.private"],
      });
      active = false;
      return route.fulfill({ json: {
        remote_chain_id: "west",
        export: { remote_chain_id: "west", local_agent_id: owner, peer_agent_id: "operator", state: "paused", revision: 8 },
      } });
    },
  });
  await page.getByText("View source trail").click();
  const check = page.getByRole("button", { name: "Check network sharing" });
  const panel = page.getByRole("region", { name: "Owner sharing" });
  const stop = panel.getByRole("button", { name: /Stop sharing through/ });
  const dialog = page.getByRole("alertdialog");
  const confirm = dialog.getByRole("button", { name: "Stop owner sharing" });
  async function review() {
    await check.press("Enter");
    await page.getByRole("button", { name: "Review owner sharing with Studio · west" }).press("Enter");
    await expect(panel).toContainText("Payroll.private");
    await expect(panel).toContainText(owner);
    await expect(panel.getByText("Payroll", { exact: true })).toBeVisible();
    await stop.press("Enter");
    await expect(confirm).toBeDisabled();
  }
  await review();
  await page.keyboard.press("Escape");
  await expect(stop).toBeFocused();
  await stop.press("Enter");
  topics.push("New project");
  await dialog.getByRole("checkbox").check();
  await confirm.click();
  await expect(panel.getByRole("alert")).toContainText("Nothing was sent");
  expect(writes).toEqual([]);
  await page.getByRole("button", { name: "Return to source trail" }).click();
  await expect(check).toBeFocused();
  await page.setViewportSize({ width: 390, height: 844 });
  await review();
  await dialog.getByRole("checkbox").check();
  await confirm.click();
  await expect(panel.getByRole("status")).toContainText("Owner sharing stopped");
  expect(writes).toEqual(["/v1/dashboard/federation/connections/west/agent-exports"]);
  await page.getByRole("button", { name: "Return to source trail" }).click();
  await check.press("Enter");
  await expect(page.locator(".mx-topic-preview")).toContainText("No matching rule through the topic owner");
});

test("owner review blocks confirmation when concurrent owner transfer changes owner_agent_id", async ({
  page,
}) => {
  await liveShell(page, (r) => r.fulfill({ json: evidenceGraph }));
  const filing = await mapFiling(page);
  const originalOwner = "b".repeat(64);
  const transferredOwner = "c".repeat(64);
  let currentOwner = originalOwner;
  const { writes } = await trainingNetwork(page, {
    read(headers) {
      const selected = headers["x-sage-review-owner"];
      return {
        sharing_version: "current",
        permissions: [
          { domain: filing.domain, read: true, copy: false },
        ],
        local_agent_review: {
          topic: filing.domain,
          operator: "operator",
          rule: {
            owner_agent_id: currentOwner,
            owner_name: currentOwner === originalOwner ? "Desk" : "Vault",
            max_classification: 2,
            revision: 7,
          },
          ...(selected && { owned_topics: [filing.domain, "Payroll"], exclusions: [] }),
        },
      };
    },
  });
  await page.getByText("View source trail").click();
  const check = page.getByRole("button", { name: "Check network sharing" });
  await check.press("Enter");
  await page.getByRole("button", { name: "Review owner sharing with Studio · west" }).press("Enter");
  const panel = page.getByRole("region", { name: "Owner sharing" });
  await expect(panel).toContainText(originalOwner);
  await panel.getByRole("button", { name: /Stop sharing through/ }).press("Enter");
  const dialog = page.getByRole("alertdialog");
  // Simulate concurrent whole-domain transfer changing owner_agent_id mid-confirmation.
  currentOwner = transferredOwner;
  await dialog.getByRole("checkbox").check();
  await dialog.getByRole("button", { name: "Stop owner sharing" }).click();
  await expect(panel.getByRole("alert")).toContainText("Nothing was sent");
  expect(writes).toEqual([]);
});

test("agent sharing review rechecks the selected author before returning to a trail", async ({
  page,
}) => {
  await liveShell(page, (r) => r.fulfill({ json: graph }));
  const { writes } = await trainingNetwork(page);
  const memory = {
    ...graph.nodes[1],
    domain: "finance.training",
    agent: "Mira",
    status: "committed",
  };
  await mapFiling(page, memory);
  let visible = true;
  const authors = [];
  await page.route("**/network/synapses", (r) => r.fulfill({ json: channels }));
  await page.route("**/memory/engrams?**", (r) => {
    const agent_id = new URL(r.request().url()).searchParams.get("agent");
    authors.push(agent_id);
    return r.fulfill({
      json: {
        agent_id,
        engrams: agent_id === "Mira" && visible ? [memory] : [],
      },
    });
  });
  const agentWindow = page.locator(".mx-channels");
  const picker = agentWindow.getByLabel("Inspect agent", { exact: true });
  await page.getByText("Agent connections", { exact: true }).click();
  await picker.selectOption("Mira");
  const source = agentWindow.getByRole("button", { name: "View source trail" });
  const check = page.getByRole("button", { name: "Check network sharing" });
  const editor = page.getByRole("dialog", { name: "Federation" });
  async function review() {
    await source.press("Enter");
    await check.press("Enter");
    await page
      .getByRole("button", { name: "Review sharing with Studio · west" })
      .press("Enter");
    await expect(
      editor.getByLabel("Allow Studio to read finance.training"),
    ).toBeVisible();
    await expect(agentWindow).toHaveCount(0);
  }
  await review();
  await editor.getByText("Return to source trail").click();
  await expect(check).toBeFocused();
  await expect(page.locator(".mx-trail")).toContainText(memory.content);
  await page.keyboard.press("Escape");
  await expect(source).toBeFocused();
  await expect(picker).toHaveValue("Mira");
  await review();
  visible = false;
  await page.keyboard.press("Escape");
  await expect(agentWindow).toContainText("Couldn’t reopen the trail");
  await expect(picker).toBeFocused();
  await expect(agentWindow).not.toContainText(memory.content);
  await expect(page.locator(".mx-trail")).toHaveCount(0);
  expect(authors.slice(-3)).toEqual(["Mira", "Mira", "Mira"]);
  expect(writes).toEqual([]);
});

test("rapid Escape and reopen while source-trail sharing lookup is in flight discards stale response", async ({
  page,
}) => {
  await liveShell(page, (r) => r.fulfill({ json: evidenceGraph }));
  const filing = await mapFiling(page);
  await trainingNetwork(page);
  let releaseFirst;
  let calls = 0;
  await page.route("**/federation/connections/west/permissions*", async (r) => {
    calls += 1;
    if (calls === 1) {
      await new Promise((resolve) => { releaseFirst = resolve; });
      return r.fulfill({
        json: {
          remote_chain_id: "west",
          local_legacy: false,
          local_paused: false,
          copy_alignment_pending: false,
          local_permissions: [
            { domain: filing.domain, read: true, write: false, copy: true },
          ],
          remote_known: true,
          remote_permissions: [],
        },
      });
    }
    return r.fulfill({
      json: {
        remote_chain_id: "west",
        local_legacy: false,
        local_paused: false,
        copy_alignment_pending: false,
        local_permissions: [],
        remote_known: true,
        remote_permissions: [],
      },
    });
  });

  await page.getByText("View source trail").click();
  const check = page.getByRole("button", { name: "Check network sharing" });
  await check.press("Enter");
  await expect.poll(() => calls).toBe(1);
  // Rapidly Escape out of source trail and reopen before first response settles.
  await page.keyboard.press("Escape");
  await expect(page.locator(".mx-trail")).toHaveCount(0);
  await page.getByText("View source trail").click();
  const checkAgain = page.getByRole("button", { name: "Check network sharing" });
  await checkAgain.press("Enter");
  await expect.poll(() => calls).toBe(2);
  releaseFirst();
  await expect(page.locator(".mx-topic-preview")).toContainText("No matching domain rule");
  await expect(page.locator(".mx-topic-preview")).not.toContainText("Read and copy offered");
});

for (const entry of ["Search", "Search library"]) {
  test(
    entry +
      " returns from network review to the same result and drops it on access change",
    async ({ page }) => {
      const send = await liveShell(page, (r) => r.fulfill({ json: graph }));
      const { writes } = await trainingNetwork(page);
      const memory = { ...libraryTask, domain_tag: "finance.training" };
      await mapFiling(page, {
        id: taskId,
        domain: memory.domain_tag,
        content: memory.content,
        agent: "Atlas",
      });
      let allowed = true;
      await page.route("**/memory/list?**", (r) => {
        const q = new URL(r.request().url()).searchParams.get("q");
        return r.fulfill({
          json: { memories: allowed && q === "Archived" ? [memory] : [] },
        });
      });
      if (entry === "Search")
        await page.goto("http://explorer.test/ui/#/search");
      else await page.getByRole("button", { name: entry }).click();
      const query = page.getByLabel("Search memory library");
      await query.fill("Archived");
      await page.getByRole("button", { name: "Inspect details" }).click();
      const source = page.getByRole("button", { name: "View source trail" });
      await source.click();
      const check = page.getByRole("button", { name: "Check network sharing" });
      const editor = page.getByRole("dialog", { name: "Federation" });
      async function review() {
        await check.press("Enter");
        await page
          .getByRole("button", { name: "Review sharing with Studio · west" })
          .press("Enter");
        await expect(
          editor.getByLabel("Allow Studio to read finance", { exact: true }),
        ).toBeChecked();
        await expect(
          editor.getByLabel("Allow Studio to read finance.payroll"),
        ).toHaveCount(0);
      }
      await review();
      await editor
        .getByRole("button", { name: "Return to source trail" })
        .click();
      await expect(check).toBeFocused();
      await page.keyboard.press("Escape");
      await expect(source).toBeFocused();
      await expect(query).toHaveValue("Archived");
      await source.click();
      await review();
      allowed = false;
      await send("access");
      await expect(editor).toHaveCount(0);
      await expect(page.locator(".memory-card")).toHaveCount(0);
      await expect(page.locator(".mx-trail")).toHaveCount(0);
      expect(writes).toEqual([]);
    },
  );
}

test("source trail opens the exact network and rechecks the record on return", async ({
  page,
}) => {
  await liveShell(page, (r) => r.fulfill({ json: evidenceGraph }));
  const root = await mapFiling(page);
  const filing = {
    ...root,
    id: "budget-source",
    domain: "finance.training",
    content: "Training budget evidence",
  };
  await page.route("**/dashboard/memory/*/lineage*", (r) => {
    const parent = r
      .request()
      .url()
      .includes("/" + root.id + "/");
    return r.fulfill({
      json: {
        chain_id: "local",
        record: parent ? root : filing,
        sources: parent ? [filing] : [],
        derivatives: [],
        signers: [],
      },
    });
  });
  const { peer, writes } = await trainingNetwork(page);
  await page.getByText("View source trail").click();
  const trail = page.locator(".mx-trail");
  const follow = trail.getByRole("button", {
    name: /Training budget evidence/,
  });
  await follow.click();
  const check = page.getByRole("button", { name: "Check network sharing" });
  const review = page.getByRole("button", {
    name: "Review sharing with Studio · west",
  });
  const dialog = page.getByRole("dialog", { name: "Federation" });
  await check.press("Enter");
  await review.press("Enter");
  await expect(
    dialog.getByRole("heading", { name: "Review sharing with Studio · west" }),
  ).toBeFocused();
  await expect(
    dialog.getByLabel("Allow Studio to read finance", { exact: true }),
  ).toBeChecked();
  await expect(
    dialog.getByLabel("Allow Studio to read finance.training"),
  ).toBeVisible();
  await expect(
    dialog.getByLabel("Allow Studio to read finance.payroll"),
  ).toHaveCount(0);
  await expect(dialog.getByText(/Offer copy \(/)).toHaveCount(0);
  await dialog.getByText("Show all domains").click();
  await expect(dialog.getByLabel("Filter existing domains")).toBeFocused();
  await expect(
    dialog.getByLabel("Allow Studio to read finance.payroll"),
  ).toBeVisible();
  await dialog.getByText("Return to source trail").click();
  await expect(check).toBeFocused();
  await expect(review).toHaveCount(0);
  await expect(trail).toContainText(filing.content);
  await trail.getByRole("button", { name: "Back", exact: true }).click();
  await expect(follow).toBeVisible();
  await follow.click();
  await check.click();
  await expect(review).toBeVisible();
  peer.peer_agent_id = "different";
  await review.click();
  await expect(dialog.getByText(/connection to west changed/)).toBeFocused();
  await expect(dialog.locator(".fed-permissions-panel")).toHaveCount(0);
  filing.content_hash = "d".repeat(64);
  await page.keyboard.press("Escape");
  await expect(page.locator(".mx-trail")).toContainText(
    "Couldn’t verify this source trail",
  );
  await expect(check).toHaveCount(0);
  expect(writes).toEqual([]);
});

test("source trail checks saved network rules locally and retires stale offers", async ({
  page,
}) => {
  await page.clock.install();
  await open(page, evidenceGraph);
  const record = {
    id: taskId,
    domain: "Design.payroll",
    author: "Lin",
    status: "committed",
    content: "Report",
    content_hash: "b".repeat(64),
  };
  await page.route("**/dashboard/memory/*/lineage", (r) =>
    r.fulfill({
      json: {
        chain_id: "local",
        record,
        signers: [],
        sources: [],
        derivatives: [],
      },
    }),
  );
  const requests = [];
  let changed = false;
  const owner = "e".repeat(64);
  const ownerRule = {
    owner_agent_id: owner,
    owner_name: "Training desk",
    max_classification: 0,
  };
  let review = { topic: record.domain, operator: "operator", rule: ownerRule };
  let direct = true;
  await page.route("**/dashboard/federation/**", (r) => {
    const url = new URL(r.request().url());
    expect(r.request().headers()["x-sage-local-topic"]).toBe(
      url.pathname.endsWith("/permissions") ? "Design.payroll" : undefined,
    );
    requests.push(
      r.request().method() +
        " " +
        url.pathname.split("/federation/")[1] +
        url.search,
    );
    if (url.pathname.endsWith("/connections"))
      return r.fulfill({
        json: {
          local_chain_id: "local",
          connections: [
            {
              remote_chain_id: "south",
              peer_agent_id: "operator",
              peer_name: "Studio",
              status: "active",
              expired: false,
              sharing_paused: true,
            },
            {
              remote_chain_id: "west",
              peer_name: "Studio",
              status: "active",
              expired: true,
              sharing_paused: false,
            },
          ],
        },
      });
    return r.fulfill({
      json: {
        remote_chain_id: changed ? "west" : "south",
        local_agent_review: review,
        local_legacy: false,
        local_paused: true,
        copy_alignment_pending: true,
        local_permissions: !direct ? [] : [
          "Design",
          "Design.payroll",
          "Design.payroll.sub",
          "Designer",
          "design",
          "*",
        ].map((domain) => ({
          domain,
          read: true,
          write: false,
          copy: domain === "Design",
        })),
      },
    });
  });
  await page.getByText("View source trail").click();
  const panel = page.getByRole("region", { name: "Network sharing rules" });
  await expect(panel).toBeVisible();
  expect(requests).toEqual([]);
  await panel.getByRole("button").press("Enter");
  await expect(panel).toContainText("Through Design · Read and copy offered");
  await expect(panel).toContainText("Design.payroll · Read only");
  await expect(panel).toContainText("All topics · Read only");
  await expect(panel).toContainText("Through the topic owner: Training desk");
  await expect(panel).toContainText("Read up to Public");
  await expect(panel).toContainText("Removing the topic rule alone");
  await expect(panel.locator("code")).toHaveText(owner);
  await expect(panel).toContainText("Network ID · south");
  await expect(panel).toContainText("Sharing paused");
  await expect(panel).toContainText("still being applied");
  await expect(panel).not.toContainText(/Designer|design|payroll.sub/);
  expect(requests).toEqual([
    "GET connections",
    "GET connections/south/permissions?live=0",
  ]);
  changed = true;
  await page.clock.fastForward(15500);
  await expect(panel.getByRole("alert")).toBeVisible();
  await expect(panel).not.toContainText("Studio");
  changed = false;
  await panel.getByText("Check again").click();
  await expect(panel).toContainText("Studio");
  record.domain = "Unrelated";
  await page.clock.fastForward(15500);
  // The record itself changed, so the old topic and its permissions must
  // disappear together. A permission-only change above keeps the trail.
  const trail = page.getByRole("dialog", { name: "Source trail" });
  await expect(trail.getByRole("alert")).toContainText("source trail changed");
  await expect(panel).toHaveCount(0);
  await expect(trail).not.toContainText(/Studio|Design\.payroll|Report/);
  expect(requests).toHaveLength(6);
  record.domain = "Design.payroll";
  direct = false;
  await trail.getByRole("button", { name: "Refresh", exact: true }).press("Enter");
  await panel.getByRole("button").press("Enter");
  const retry = panel.getByText("Check again");
  await expect(panel).toContainText("No matching domain rule");
  await expect(panel).toContainText("Read up to Public");
  await expect(panel).not.toContainText("Removing the topic rule alone");
  for (const invalid of [
    undefined,
    { topic: "Design", operator: "operator", rule: ownerRule },
    { topic: record.domain, operator: "old", rule: ownerRule },
    { topic: record.domain, operator: "operator", rule: { ...ownerRule, max_classification: 5 } },
  ]) {
    review = invalid;
    await page.clock.fastForward(15500);
    await expect(panel.getByRole("alert")).toBeVisible();
    await expect(panel).not.toContainText(owner);
    await retry.click();
    await expect(panel).toContainText("Couldn’t verify sharing through the topic owner");
    await expect(panel).not.toContainText("No matching rule through the topic owner");
    review = { topic: record.domain, operator: "operator", rule: null };
    await page.clock.fastForward(15500);
    await expect(panel.getByRole("alert")).toBeVisible();
    await retry.click();
    await expect(panel).toContainText("No matching rule through the topic owner");
  }
});

test("local comparison rechecks both same-name IDs and withdraws conflicting evidence", async ({ page }) => {
  await page.clock.install();
  await open(page, evidenceGraph);
  await page.setViewportSize({ width: 350, height: 780 });
  const ids = ["a".repeat(64), "b".repeat(64)];
  const record = { id: taskId, domain: "Design", author: "Lin", status: "committed",
    content: "Report", content_hash: "d".repeat(64) };
  await page.route("**/dashboard/memory/*/lineage", r => r.fulfill({ json: {
    chain_id: "local", record, signers: [], sources: [], derivatives: [],
  } }));
  let revision = 1;
  await page.route("**/dashboard/network/access", r => r.fulfill({
    json: {
      ...accessState(...ids.map((agent_id, i) => ({
        ...enrolled, agent_id, clearance: 2, profile: i ? "read_only" : "standard",
      }))),
      group_authority_active: true,
      groups: [{ ...localGroup, members: ids, member_authority: "read_write_modify", revision }],
    },
  }));
  let changed = false, calls = [];
  await page.route("**/dashboard/memory/*/read-preview", r => {
    const body = r.request().postDataJSON();
    calls.push(body.agent_id);
    const first = body.agent_id === ids[0];
    return r.fulfill({ json: { ...body, memory_id: taskId, allowed: first,
      classification: changed && !first ? 3 : 1, clearance: 2,
      checked_at: new Date().toISOString(),
      topic_access: { topic: "Design", write: first ? "allowed" : "missing_write_grant",
        modify: first ? "unavailable" : "foreign_write_restricted" },
    } });
  });
  const panel = page.locator(".mx-read-preview");
  await page.getByText("View source trail").click();
  await panel.getByText("Check local access").click();
  await panel.getByLabel("Local agent").selectOption(ids[0]);
  await expect(panel.getByRole("status")).toHaveText("Read allowed");
  const start = panel.getByText("Compare another agent");
  await start.press("Enter");
  const other = panel.getByLabel("Compare with");
  await expect(other).toBeFocused();
  await expect(other.locator("option")).toHaveCount(2);
  await other.selectOption(ids[1]);
  const table = panel.getByRole("table");
  await expect(table.getByRole("columnheader")).toHaveText(["Permission", "A · Reviewer", "B · Reviewer"]);
  await expect(panel.locator("code")).toHaveText(ids);
  await expect(table.getByRole("cell")).toHaveText([
    "Allowed", "Not allowed", "Allowed", "Not allowed", "Not verified", "Not allowed",
    "Confidential", "Confidential",
  ]);
  expect(calls.slice(1).sort()).toEqual(ids);
  await expect(panel).toContainText("Clearance covers this level");
  await expect(panel).toContainText("Write: No matching permission");
  await expect(panel).toContainText("Modify: The agent’s profile limits changes");
  await expect(panel).toContainText("Modify: SAGE couldn’t verify");
  const settings = panel.getByRole("region", { name: "Local settings comparison" });
  await settings.getByRole("button").press("Enter");
  await expect(settings.getByRole("row", { name: /Profile/ }).getByRole("cell"))
    .toHaveText(["Standard", "Read-only"]);
  await expect(settings.getByText("Group ID · lab_a")).toHaveCount(2);
  await expect(settings).toContainText("Read-only blocks changes");
  await expect(settings.getByRole("link")).toHaveCount(0);
  expect(await panel.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
  await settings.getByRole("button").press("Enter");
  await expect(settings.getByRole("button")).toBeFocused();
  await expect(settings.getByRole("table")).toHaveCount(0);
  expect(await panel.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
  await panel.getByText("End comparison").press("Enter");
  await expect(start).toBeFocused();
  await expect(table).toHaveCount(0);
  await expect(panel.getByRole("status")).toHaveText("Read allowed");
  await start.press("Enter");
  await other.selectOption(ids[1]);
  await expect(table).toBeVisible();
  await settings.getByRole("button").click();
  await expect(settings.getByRole("table")).toBeVisible();
  revision++;
  await page.clock.fastForward(15500);
  await expect(panel.getByRole("alert")).toBeVisible();
  await expect(table).toHaveCount(0);
  await expect(panel).not.toContainText("Research");
  await panel.getByRole("button", { name: "Check again", exact: true }).click();
  await panel.getByLabel("Local agent").selectOption(ids[0]);
  await start.press("Enter");
  await other.selectOption(ids[1]);
  await expect(table).toBeVisible();
  changed = true;
  await page.clock.fastForward(15500);
  await expect(panel.getByRole("alert")).toBeVisible();
  await expect(table).toHaveCount(0);
  await expect(panel).not.toContainText("Allowed");
});

test("source trail checks exact local read policy without stale decisions", async ({
  page,
}) => {
  await page.clock.install();
  await open(page, evidenceGraph);
  const peer = "a".repeat(64);
  const shared = {
    ...localGroup,
    members: ["Mira", peer],
    member_authority: "read_write_modify",
  };
  let allowed = true,
    levels = { classification: 0, clearance: 2, topic_access: {
      topic: "Design", write: "foreign_write_restricted", modify: "foreign_write_restricted",
    } },
    wrong = false,
    roster = [
      enrolled,
      { ...enrolled, agent_id: peer, clearance: 2, profile: "read_only", home_domain: "review.home" },
      { ...enrolled, agent_id: "waiting", needs_approval: true },
    ];
  const record = {
    id: taskId,
    domain: "Design",
    author: "Lin",
    status: "committed",
    content: "Report",
    content_hash: "b".repeat(64),
  };
  await page.route("**/dashboard/memory/*/lineage", (r) =>
    r.fulfill({
      json: {
        chain_id: "local",
        record,
        signers: [],
        sources: [],
        derivatives: [],
      },
    }),
  );
  await page.route("**/dashboard/network/access", (r) =>
    r.fulfill({
      json: {
        ...accessState(...roster),
        group_authority_active: true,
        groups: [shared, { ...localGroup, group_id: "other", members: ["Mira"] }],
      },
    }),
  );
  const requests = [];
  await page.route("**/dashboard/memory/*/read-preview", (r) => {
    const body = r.request().postDataJSON();
    requests.push(body);
    return r.fulfill({
      json: {
        ...body,
        agent_id: wrong ? "someone-else" : body.agent_id,
        memory_id: taskId,
        ...levels,
        allowed,
        checked_at: "2026-12-10T10:00:00Z",
      },
    });
  });
  await page.getByText("View source trail").click();
  await page.setViewportSize({ width: 390, height: 844 });
  const panel = page.locator(".mx-read-preview");
  const toggle = panel.getByRole("button", { name: "Check local access" });
  await toggle.press("Enter");
  const select = panel.getByRole("combobox");
  await expect(select).toBeFocused();
  await expect(select.locator("option")).toHaveCount(3);
  await select.selectOption(peer);
  await expect(panel.getByRole("status")).toHaveText("Read allowed");
  await expect(panel.locator("dd")).toHaveText([
    "Public · Level 0",
    "Confidential · Level 2",
  ]);
  const actions = panel.getByRole("region", { name: "Local topic permissions" });
  await expect(actions.locator("strong")).toHaveText(["Not allowed", "Not allowed"]);
  await expect(actions).toContainText("profile limits changes");
  const guide = panel.getByText("How access works");
  await guide.press("Enter");
  await expect(panel.getByText(/does not publish a memory/)).toBeVisible();
  await expect(panel.getByText(/Private means keeping information here/)).toBeVisible();
  await guide.press("Enter");
  const review = panel.getByRole("button", { name: "Review profile and groups" });
  await review.press("Enter");
  const settings = panel.getByRole("region", { name: "Selected agent’s local settings" });
  await expect(settings.locator("dd")).toHaveText(["Member", "Read-only", "review.home"]);
  await expect(settings.getByRole("listitem")).toHaveCount(1);
  await expect(settings).toContainText("Read + write + modify");
  await expect(settings).toContainText("Read-only blocks changes");
  await expect(settings.getByRole("link")).toHaveCount(0);
  await expect(settings).not.toContainText("mira-lab");
  await panel.getByText("Hide profile and groups").press("Enter");
  await expect(review).toBeFocused();
  const close = page
    .locator(".mx-trail")
    .getByRole("button", { name: "Close", exact: true });
  await close.click({ trial: true, timeout: 2000 });
  await expect(page.locator(".mx-trail")).not.toContainText("Invalid Date");
  expect(requests).toEqual([
    { chain_id: "local", agent_id: peer, content_hash: record.content_hash },
  ]);
  await expect(panel.locator("code")).toHaveText(peer);
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  // A topic change alone must retire the old answer.
  levels.topic_access.write = "allowed";
  await page.clock.fastForward(15500);
  await expect(panel.getByRole("alert")).toBeVisible();
  await expect(actions).toHaveCount(0);
  await panel.getByRole("button", { name: "Check again", exact: true }).click();
  await select.selectOption("Mira");
  await expect(actions.locator("strong")).toHaveText(["Allowed", "Not allowed"]);
  // A changed clearance must clear the evidence even if Read stays allowed.
  levels.clearance = 1;
  await page.clock.fastForward(15500);
  await expect(panel.getByRole("alert")).toBeVisible();
  await expect(panel).not.toContainText("Read allowed");
  await expect(panel.locator("dd")).toHaveCount(0);
  allowed = false;
  await panel.getByRole("button", { name: "Check again", exact: true }).click();
  await expect(select).toBeFocused();
  await select.selectOption("Mira");
  await expect(panel.getByRole("status")).toHaveText("Read not allowed");
  await expect(panel).toContainText("clearance covers this level");
  allowed = true;
  await page.clock.fastForward(15500);
  await expect(panel.getByRole("alert")).toBeVisible();
  await expect(panel).not.toContainText("Read not allowed");
  await panel.getByRole("button", { name: "Check again", exact: true }).click();
  await expect(select).toBeFocused();
  allowed = false;
  levels = { classification: 4, clearance: 1 };
  await select.selectOption(peer);
  await expect(panel).toContainText("above the agent’s clearance");
  allowed = true;
  await select.selectOption("Mira");
  await expect(panel).toContainText("under an earlier access rule");
  levels = {};
  await select.selectOption(peer);
  await expect(panel).toContainText("didn’t report the access levels");
  await expect(panel.locator("dd")).toHaveCount(0);
  await expect(panel).toContainText("Write and Modify weren’t checked");
  levels = { classification: 0, clearance: 2, topic_access: {
    topic: "Design", write: "unavailable", modify: "missing_write_grant",
  } };
  await select.selectOption("Mira");
  await expect(actions.locator("strong")).toHaveText(["Not verified", "Not allowed"]);
  levels.topic_access.topic = "Other";
  await select.selectOption(peer);
  await expect(panel.getByRole("alert")).toBeVisible();
  await expect(actions).toHaveCount(0);
  await panel.getByRole("button", { name: "Check again", exact: true }).click();
  levels = { classification: 2 };
  await select.selectOption("Mira");
  await expect(panel.getByRole("alert")).toBeVisible();
  await expect(panel).not.toContainText("Read allowed");
  await panel.getByRole("button", { name: "Check again", exact: true }).click();
  await expect(select).toBeFocused();
  levels = { classification: 0, clearance: 1 };
  wrong = true;
  allowed = true;
  await select.selectOption(peer);
  await expect(panel.getByRole("alert")).toBeVisible();
  await expect(panel).not.toContainText("Read allowed");
  await panel.getByRole("button", { name: "Check again", exact: true }).click();
  await expect(select).toBeFocused();
  wrong = false;
  await select.selectOption(peer);
  await review.press("Enter");
  // A conflicting clearance must not be shown alongside a positive result.
  await expect(panel.getByRole("alert")).toBeVisible();
  await expect(settings).toHaveCount(0);
  await expect(panel).not.toContainText("Read allowed");
  levels.clearance = 2;
  await panel.getByRole("button", { name: "Check again", exact: true }).click();
  await expect(select).toBeFocused();
  await select.selectOption(peer);
  await review.press("Enter");
  await expect(settings).toContainText("review.home");
  shared.revision++;
  await page.clock.fastForward(15500);
  await expect(panel.getByRole("alert")).toBeVisible();
  await expect(panel.getByText("Hide local access")).toBeFocused();
  await expect(panel).not.toContainText("review.home");
  await expect(panel).not.toContainText("Read allowed");
  await panel.getByText("Hide local access").click();
  roster = [];
  await toggle.click();
  await expect(panel).toContainText("No active local agents");
});
