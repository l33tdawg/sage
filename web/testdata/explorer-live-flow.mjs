import { createInterface } from "node:readline";
import { expect } from "@playwright/test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createHash } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";

async function api(node, name, ...args) {
  return node.page.evaluate(
    async ({ name, args }) => {
      const api = await import("/ui/js/api.js");
      return api[name](...args);
    },
    { name, args },
  );
}
export async function connect(a, b) {
  const { session_id, otpauth_uri } = await api(
    a,
    "fedHostCreate",
    a.endpoint,
    "",
  );
  const { return_uri } = await api(b, "fedGuestScan", otpauth_uri, b.endpoint);
  await api(a, "fedHostScanReturn", session_id, return_uri);
  const grant = {
    max_clearance: 4,
    allowed_domains: [],
    mode: "exchange",
    direction: "both",
  };
  const { code_g } = await api(b, "fedGuestRequest", {
    session_id,
    endpoint: b.endpoint,
    ...grant,
  });
  await api(a, "fedHostApprove", session_id, { ...grant, typed_code: code_g });
  const { host_scope } = await api(b, "fedGuestStatus", session_id);
  await api(b, "fedGuestConfirm", {
    session_id,
    endpoint: b.endpoint,
    host_scope,
  });
}

async function pair(a, b) {
  await connect(a, b);
  for (const n of [a, b]) {
    const { connections } = await api(n, "fedConnections");
    assert.equal(connections.length, 1);
    assert.equal(connections[0].status, "active");
    if (n.peer) assert.equal(connections[0].remote_chain_id, n.peer);
    n.peer = connections[0].remote_chain_id;
    assert.ok(n.peer);
  }
  console.log("Paired");
}
async function lineage(n, id) {
  return n.page.evaluate(async (id) => {
    const res = await fetch(
      "/v1/dashboard/memory/" + encodeURIComponent(id) + "/lineage",
      { cache: "no-store" },
    );
    if (res.status === 404) return null;
    if (!res.ok) throw Error("Source trail status " + res.status);
    return res.json();
  }, id);
}
async function waitForRecord(n, id) {
  for (let i = 0; i < 65; i++) {
    const row = await lineage(n, id);
    if (row) return row;
    await delay(1000);
  }
  throw Error("No visible committed record on " + n.name);
}
async function mcp(
  binary,
  n,
  name,
  args,
  identity = {},
  afterClaim,
  legacyReply = false,
) {
  return runStdio(
    binary,
    n.home,
    {
      ...n.env,
      SAGE_PROVIDER: "mynah",
      SAGE_PROJECT: "voice-bridge-" + n.name,
      SAGE_IDENTITY_PATH: n.env.SAGE_VENDORED_AGENT_KEY_FILE,
      ...identity,
    },
    name,
    args,
    undefined,
    undefined,
    afterClaim,
    legacyReply,
  );
}

export async function runStdio(
  binary,
  cwd,
  env,
  name,
  args,
  signal,
  verifyBoot,
  afterClaim,
  legacyReply = false,
) {
  const cp = spawn(binary, ["mcp"], {
    cwd,
    env,
    signal,
    stdio: ["pipe", "pipe", "ignore"],
    timeout: 90000,
  });
  const lines = createInterface({ input: cp.stdout })[Symbol.asyncIterator]();
  const done = once(cp, "close");
  const requests = [
    [
      "initialize",
      {
        protocolVersion: "2024-11-05",
        capabilities: {},
        clientInfo: { name: "explorer-live", version: "1" },
      },
    ],
    ...(name !== "sage_inception"
      ? [["tools/call", { name: "sage_inception", arguments: {} }]]
      : []),
    [
      "tools/call",
      {
        name,
        arguments: args,
      },
    ],
  ];
  let reply;
  try {
    for (const [i, [method, params]] of requests.entries()) {
      const id = i + 1;
      cp.stdin.write(
        JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n",
      );
      do {
        const line = await lines.next();
        if (line.done) throw Error("MCP closed before " + method);
        reply = JSON.parse(line.value);
      } while (reply.id !== id);
      if (reply.error) throw Error(name + ": " + reply.error.message);
      // A reply must come from the very process that claimed the message.
      // Pause between calls so the dashboard can inspect the claimed state.
      if (
        afterClaim &&
        params.name === "sage_message_claim" &&
        !reply.result.isError
      ) {
        const claim = JSON.parse(reply.result.content[0].text);
        assert.equal(claim.message_id, args.message_id);
        assert.equal(claim.status, "claimed");
        const result = await afterClaim(claim.item);
        requests.push([
          "tools/call",
          {
            name: legacyReply ? "sage_pipe_result" : "sage_message_reply",
            arguments: legacyReply
              ? { pipe_id: args.message_id, result }
              : { message_id: args.message_id, result },
          },
        ]);
      }
      if (verifyBoot && params.name === "sage_inception") {
        if (reply.result.isError) throw Error("Inception failed");
        verifyBoot(JSON.parse(reply.result.content[0].text));
      }
    }
  } finally {
    cp.stdin.end();
    assert.equal((await done)[0], 0);
  }
  const text = reply.result.content[0].text;
  if (reply.result.isError) throw Error(name + ": " + text.slice(0, 200));
  return JSON.parse(text);
}
export {
  api,
  mcp,
  waitForRecord,
  openMap,
  pair,
  file,
  verifyCopy,
  localID,
  checkAbsent,
};
async function file(binary, n, content, domain = n.domain) {
  const result = await mcp(binary, n, "sage_remember", {
    content,
    domain,
    type: "fact",
    confidence: 0.97,
  });
  assert.equal(result.committed, true, result.error || "Missing source commit");
  assert.ok(result.memory_id);
  const trail = await waitForRecord(n, result.memory_id);
  assert.equal(trail.record.content, content);
  assert.equal(trail.record.domain, domain);
  console.log("Source committed");
  return trail;
}
function localID(record) {
  return createHash("sha256")
    .update("sync1|" + record.chain_id + "|" + record.record.id)
    .digest("hex");
}
async function verifyCopy(n, record) {
  const copy = await waitForRecord(n, localID(record));
  assert.equal(copy.record.content, record.record.content);
  assert.equal(copy.record.content_hash, record.record.content_hash);
  assert.deepEqual(copy.copy_origin, {
    chain_id: record.chain_id,
    memory_id: record.record.id,
    ...(record.local_task ? { task_copy: true } : {}),
  });
  assert.notEqual(copy.chain_id, record.chain_id);
  console.log("Copy verified");
}
async function checkAbsent(n, record) {
  // Span a full 30-second outbox scan, not just the commit notification.
  const end = Date.now() + 32000;
  do {
    assert.equal(await lineage(n, localID(record)), null);
    await delay(1000);
  } while (Date.now() < end);
  assert.equal(await lineage(n, localID(record)), null);
}
async function openMap(n) {
  await api(n, "saveOnboarding", true);
  await n.page.evaluate(() => localStorage.setItem("sage-help-dismissed", "1"));
  await n.page.reload({ waitUntil: "domcontentloaded" });
}
const button = (scope, name) => scope.getByRole("button", { name });
async function domains(n, domain, count, state) {
  await openMap(n);
  const page = n.page;
  await page.locator(".mx-options-toggle").click();
  await page.getByLabel("Memory colors").selectOption("domain");
  await page.locator(".mx-options-toggle").click();
  const key = page.locator(".mx-domain-key");
  const toggle = key.getByRole("button");
  if ((await toggle.getAttribute("aria-expanded")) === "false")
    await toggle.click();
  await expect(
    key.locator("li").filter({ hasText: domain }).locator("b"),
  ).toHaveText(String(count), { timeout: 20000 });
  await expect(page.locator('[data-tour="scope"]')).not.toContainText(
    "Cached map",
    { timeout: 20000 },
  );
  await button(page, "Browse domains").click();
  const dialog = page.locator(".mx-domains");
  await dialog.getByLabel("Filter domains").fill(domain);
  await button(dialog, "Check sharing").click();
  await expect(button(dialog, "Refresh sharing")).toBeEnabled();
  const row = dialog
    .locator(".mx-domain-list button")
    .filter({ hasText: domain });
  await expect(row).toContainText(count + " on node");
  await expect(row).toContainText(count + " loaded");
  await expect(row).toContainText("Includes copies from explorer-a · " + count);
  const shared = dialog.getByRole("region", { name: "What other networks offer you" }).locator(".mx-domain-peer");
  if (state === "active" || state === "resumed") {
    await expect(shared).toContainText("Read and copy · Save here selected");
  } else if (state === "paused" || state === "withdrawn") {
    await expect(shared).toContainText(
      state === "paused"
        ? "Sharing paused · Save here selected"
        : "Copy no longer offered · Save here selected",
    );
    await expect(shared).not.toContainText("Read and copy");
  } else {
    await expect(shared).toHaveCount(0);
    await expect(dialog).toContainText("No matching shared domains.");
  }
  console.log("Verified domain counts and sources:", state);
  await button(dialog, "Close").click();
}
export async function exercise(a, b, binary, signal, restart) {
  signal.addEventListener(
    "abort",
    () => {
      for (const node of [a, b]) node.page.close().catch(() => {});
    },
    { once: true },
  );
  await pair(a, b);
  const task = await mcp(binary, a, "sage_task", {
    content:
      "Review the orchid telescope findings from the mountain observatory",
    status: "in_progress",
  });
  assert.ok(task.memory_id, task.error);
  const record = await waitForRecord(a, task.memory_id);
  assert.equal(record.chain_id, b.peer);
  assert.equal(record.record.domain, a.domain);
  assert.equal(record.local_task, true);
  const ownership = () => api(a, "fetchTaskOwnership", task.memory_id);
  const original = await ownership();
  assert.equal(original.task_picked_up_by, task.assignee);
  async function checkTaskCopy() {
    await verifyCopy(b, record);
    const id = localID(record);
    const trail = await lineage(b, id);
    assert.ok(!trail.local_task && !trail.message_citation);
    const rows = await api(b, "fetchMemories", {
      domain: a.domain,
      status: "active",
    });
    const row = rows.memories.find((r) => r.memory_id === id);
    assert.equal(row.memory_type, "fact");
    assert.ok(!row.task_status && !row.assignee && !row.task_picked_up_by);
    for (const key of [id, task.memory_id]) {
      const status = await b.page.evaluate(
        async (key) =>
          (await fetch("/v1/dashboard/tasks/" + key + "/ownership")).status,
        key,
      );
      assert.equal(status, 404);
    }
    await openMap(b);
    await b.page.locator(".mx-list").getByText(record.record.content).click();
    await button(b.page, "View source trail").click();
    const origin = b.page.getByRole("region", { name: "Copy origin" });
    await expect(origin).toContainText("Task copied as a fact");
    await expect(origin).toContainText(record.chain_id);
    await expect(origin).toContainText(task.memory_id);
    await expect(button(b.page, "Task ownership")).toHaveCount(0);
    await expect(
      button(b.page, "Search local messages for this copy"),
    ).toBeVisible();
    assert.deepEqual(await ownership(), original);
    console.log("Verified task origin and local fact boundary");
  }
  const grant = [{ domain: a.domain, read: true, copy: true }];
  await api(
    a,
    "fedPermissionsSet",
    a.peer,
    grant,
    (await api(a, "fedPermissionsGet", a.peer, false)).sharing_version,
  );
  await api(
    b,
    "fedSyncSet",
    b.peer,
    [a.domain],
    (await api(b, "fedSyncGet", b.peer)).subscription_version,
  );
  await checkTaskCopy();
  await domains(b, a.domain, 1, "active");
  await openMap(a);
  await button(a.page, "Connect agent").click({ timeout: 10000 });
  await button(a.page, /Pair independent SAGE networks/).click();
  const dialog = a.page.getByRole("alertdialog");
  await button(a.page, /Pause sharing with/).click();
  await button(dialog, "Pause sharing").click();
  const resume = button(a.page, /Resume sharing with/);
  await expect(resume).toBeVisible();
  const held = await file(
    binary,
    a,
    "Cobalt freight manifests arrived at the eastern terminal",
  );
  await resume.click();
  await button(dialog, "Keep paused").click();
  await expect(resume).toBeFocused();
  console.log("Checking paused delivery");
  await domains(b, a.domain, 1, "paused");
  await checkAbsent(b, held);
  await resume.click();
  await button(dialog, "Resume sharing").click();
  await expect(button(a.page, /Pause sharing with/)).toBeVisible();
  await verifyCopy(b, held);
  await domains(b, a.domain, 2, "resumed");
  await api(
    a,
    "fedPermissionsSet",
    a.peer,
    [],
    (await api(a, "fedPermissionsGet", a.peer, false)).sharing_version,
  );
  const withheld = await file(
    binary,
    a,
    "Winter citrus inventory for the southern orchard",
  );
  console.log("Checking withdrawn delivery");
  await checkAbsent(b, withheld);
  await domains(b, a.domain, 2, "withdrawn");
  await api(a, "fedRevoke", a.peer);
  for (const n of [a, b]) {
    await expect
      .poll(
        async () =>
          (await api(n, "fedConnections")).connections.find(
            (c) => c.remote_chain_id === n.peer,
          )?.status,
        { timeout: 20000 },
      )
      .toBe("revoked");
  }
  await openMap(b);
  await b.page.locator(".mx-list").getByText(held.record.content).click();
  await button(b.page, "View source trail").click();
  const origin = b.page.getByRole("region", { name: "Copy origin" });
  await expect(origin).toContainText(held.chain_id);
  await expect(origin).toContainText(held.record.id);
  console.log("Retained trail verified after revocation");
  await restart(b);
  await checkTaskCopy();
  await domains(b, a.domain, 2, "revoked");
  await pair(a, b);
  for (const node of [a, b]) {
    const p = await api(node, "fedPermissionsGet", node.peer, false);
    assert.equal(
      p.local_permissions.filter((row) => row.read || row.copy).length,
      0,
    );
    const controls = await api(node, "fedSyncGet", node.peer);
    assert.deepEqual(controls.subscribe_domains, []);
    assert.deepEqual(controls.publish_domains, []);
  }
  await verifyCopy(b, held);
  await checkTaskCopy();
  await domains(b, a.domain, 2, "re-paired");
  await checkAbsent(b, withheld);
  console.log("PASS: native Explorer delivery and fresh consent");
}

export async function exerciseMixed(a, b, binary, restart) {
  await pair(a, b);
  const record = await file(binary, a, "Mixed release lunar calendar");
  await api(
    a,
    "fedPermissionsSet",
    a.peer,
    [{ domain: a.domain, read: true, copy: true }],
    (await api(a, "fedPermissionsGet", a.peer, false)).sharing_version,
  );
  assert.equal(
    (await api(b, "fedSyncGet", b.peer)).subscription_version,
    undefined,
  );
  await api(b, "fedSyncSet", b.peer, [a.domain]);
  await expect
    .poll(
      async () => {
        const { memories } = await api(b, "fetchMemories", {
          domain: a.domain,
          status: "active",
        });
        return memories?.some((row) => row.memory_id === localID(record));
      },
      { timeout: 65000 },
    )
    .toBe(true);
  console.log("Older SAGE received the agreed copy");

  // Load only the new dashboard assets; all data still comes from the old daemon.
  const preview = await b.page.context().browser().newPage();
  await preview.route(b.origin + "/ui/**", async (route) => {
    const url = new URL(route.request().url());
    await route.fulfill({
      response: await preview.request.get(a.origin + url.pathname + url.search),
    });
  });
  await preview.goto(b.origin + "/ui/#/explore");
  const openIncoming = async (node) => {
    await openMap(node);
    const page = node.page;
    await button(page, "Connect agent").click({ timeout: 10000 });
    await button(page, /Pair independent SAGE networks/).click();
    await page.locator(".fed-conn-expand").click();
    await page.locator(".fed-memory-settings > summary").click();
    await page.getByRole("tab", { name: /What I receive/ }).click();
    const choice = page.getByLabel(
      "Save synchronized copies of " + a.domain + " on this computer",
    );
    await expect(choice).toBeChecked();
    return choice;
  };
  await expect(await openIncoming({ ...b, page: preview })).toBeDisabled();
  await expect(
    preview.getByText(/Topics marked Save here can still receive copies/),
  ).toBeVisible();
  await preview.close();
  console.log(
    "Current dashboard confirmed the older saved choice as view only",
  );

  // Keep the loaded v11 API module across an in-place upgrade.
  await restart(b, null, { keepPage: true });
  for (const action of ["fedSyncSet", "fedPermissionsSet"]) {
    const status = await b.page.evaluate(
      async ({ action, peer }) => {
        const client = await import("/ui/js/api.js");
        return client[action](peer, []).then(
          () => 200,
          (error) => error.status,
        );
      },
      { action, peer: b.peer },
    );
    assert.equal(status, 428, action);
  }
  assert.deepEqual((await api(b, "fedSyncGet", b.peer)).subscribe_domains, [
    a.domain,
  ]);
  console.log("Upgraded SAGE rejected unreviewed edits from the old dashboard");
  await b.page.reload({ waitUntil: "domcontentloaded" });
  const choice = await openIncoming(b);
  await choice.uncheck();
  await button(b.page, "Save copy choices").first().click();
  await expect(
    b.page.getByRole("region", { name: "Unsaved changes" }),
  ).toHaveCount(0);
  assert.deepEqual((await api(b, "fedSyncGet", b.peer)).subscribe_domains, []);
  await verifyCopy(b, record);
  console.log(
    "PASS: mixed versions, upgrade, stopping copies and retained ownership",
  );
}

export async function exerciseOverlap(a, b, binary) {
  await pair(a, b);
  const parent = a.domain;
  const child = parent + ".observatory";
  const seed = await file(binary, a, "The lunar survey starts in June", child);
  await openMap(a);
  const page = a.page;
  await button(page, "Connect agent").click({ timeout: 10000 });
  await button(page, /Pair independent SAGE networks/).click();
  await page.locator(".fed-conn-expand").click();
  await page.locator(".fed-memory-settings > summary").click();
  const review = page.getByRole("region", { name: "Unsaved changes" });
  const field = (operation, domain) =>
    page.getByRole("checkbox", {
      name: new RegExp(
        "to " + operation + " " + domain.replaceAll(".", "[.]") + "$",
      ),
    });
  async function save(expected) {
    await button(page, "Save what I share").first().click();
    if (expected.length === 2)
      await button(page.getByRole("alertdialog"), "Grant access").click();
    await expect(review).toHaveCount(0, { timeout: 30000 });
    const result = await api(a, "fedPermissionsGet", a.peer, false);
    assert.deepEqual(
      result.local_permissions
        .filter((r) => r.read && r.copy)
        .map((r) => r.domain)
        .sort(),
      expected,
    );
  }
  await field("copy", parent).check();
  await expect(review).toContainText(
    child + " · Read + Copy through " + parent,
  );
  const dialog = page.getByRole("alertdialog");
  const confirm = button(dialog, "Grant access");
  const include = dialog.getByRole("checkbox", {
    name: /Include the additional/,
  });
  const openReview = () => button(page, "Save what I share").first().click();
  await openReview();
  await expect(confirm).toBeDisabled();
  await include.check();
  await page.keyboard.press("Escape");
  await expect(dialog).toHaveCount(0);
  const unchanged = await api(a, "fedPermissionsGet", a.peer, false);
  assert.equal(unchanged.local_permissions?.length ?? 0, 0);
  await openReview();
  await expect(include).not.toBeChecked();
  await include.check();
  await confirm.click();
  await expect(review).toHaveCount(0, { timeout: 30000 });
  const granted = await api(a, "fedPermissionsGet", a.peer, false);
  assert.deepEqual(
    granted.local_permissions.map((r) => r.domain),
    [parent],
  );
  await field("copy", child).check();
  // A second editor revokes the parent while this editor has an unsaved child.
  await api(a, "fedPermissionsSet", a.peer, [], granted.sharing_version);
  await openReview();
  await confirm.click();
  const reload = button(page, "Discard outgoing draft and reload");
  await expect(reload).toBeFocused();
  const revoked = await api(a, "fedPermissionsGet", a.peer, false);
  assert.deepEqual(revoked.local_permissions, []);
  await reload.press("Enter");
  const revokedRules = page.getByRole("region", {
    name: "Changes to saved sharing rules",
  });
  await expect(revokedRules).toContainText(parent);
  await expect(revokedRules).toContainText("Read + Copy → No direct rule");
  await expect(revokedRules).not.toContainText(child);
  await expect(field("copy", child)).not.toBeChecked();
  await expect(field("copy", parent)).not.toBeChecked();
  console.log("Verified stale draft cannot restore revoked access");
  await field("copy", parent).check();
  await field("copy", child).check();
  await save([parent, child]);
  await api(
    b,
    "fedSyncSet",
    b.peer,
    [parent, child],
    (await api(b, "fedSyncGet", b.peer)).subscription_version,
  );
  await verifyCopy(b, seed);
  console.log("Verified broader sharing review, cancellation and delivery");
  await field("read", child).uncheck();
  await expect(review).toContainText("Broader rules after saving: " + parent);
  await save([parent]);
  await openMap(b);
  await button(b.page, "Connect agent").click({ timeout: 10000 });
  await button(b.page, /Pair independent SAGE networks/).click();
  await b.page.locator(".fed-conn-expand").click();
  await b.page.locator(".fed-memory-settings > summary").click();
  await b.page.getByRole("tab", { name: /What I receive/ }).click();
  const incoming = b.page.locator(".fed-perm-remote");
  const refresh = async () => {
    await button(incoming, /^Refresh$/).click();
    await expect(button(incoming, /^Refresh$/)).toBeEnabled();
  };
  await refresh();
  const saveChild = incoming.getByLabel(
    "Save synchronized copies of " + child + " on this computer",
  );
  await expect(saveChild).toHaveAccessibleDescription(
    "Broader offers: " +
      parent +
      " (Read + Copy). Included in Save here: " +
      parent +
      ".",
    { timeout: 15000 },
  );
  await expect(incoming).not.toContainText("copy no longer offered");
  await saveChild.uncheck();
  await expect(
    incoming.getByRole("region", { name: "Unsaved changes" }),
  ).toContainText("Save here still covers this topic through: " + parent);
  // Another editor stops all copies. The open draft still includes the parent.
  const snapshot = await api(b, "fedSyncGet", b.peer);
  await api(b, "fedSyncSet", b.peer, [], snapshot.subscription_version);
  await button(incoming, "Save copy choices").first().click();
  const reloadIncoming = button(incoming, "Discard incoming draft and reload");
  await expect(reloadIncoming).toBeFocused();
  const stopped = await api(b, "fedSyncGet", b.peer);
  assert.deepEqual(stopped.subscribe_domains, []);
  await reloadIncoming.press("Enter");
  const stoppedChoices = incoming.getByRole("region", {
    name: "Changes to saved copy choices",
  });
  await expect(stoppedChoices.getByRole("listitem")).toHaveCount(2);
  await expect(stoppedChoices).toContainText(child);
  await expect(stoppedChoices).toContainText("Save here → No direct rule");
  const saveParent = incoming.getByLabel(
    "Save synchronized copies of " + parent + " on this computer",
  );
  await expect(saveParent).not.toBeChecked();
  await expect(reloadIncoming).toHaveCount(0);
  await verifyCopy(b, seed);
  const duringStop = await file(
    binary,
    a,
    "A new observation arrived while copies were stopped",
    child,
  );
  await checkAbsent(b, duringStop);
  console.log("Verified stale incoming draft cannot restart stopped copies");
  await saveParent.check();
  await button(incoming, "Save copy choices").first().click();
  await button(b.page.getByRole("alertdialog"), "Start sync").click();
  await expect(button(incoming, "Save copy choices").first()).toBeDisabled();
  await expect
    .poll(async () => (await api(b, "fedSyncGet", b.peer)).subscribe_domains, {
      timeout: 20000,
    })
    .toEqual([parent]);
  await verifyCopy(b, duringStop);
  console.log(
    "Child rule and child subscription removed; checking parent coverage",
  );
  await verifyCopy(
    b,
    await file(binary, a, "Cloud cover cleared before sunrise", child),
  );
  await field("copy", child).check();
  await save([parent, child]);
  await field("read", parent).uncheck();
  await expect(review).toContainText("Separate rules remain for: " + child);
  await save([child]);
  await refresh();
  await expect(incoming).toContainText(
    "Copy is offered for some topics below this one",
    { timeout: 15000 },
  );
  await expect(saveChild).not.toBeChecked();
  await expect(saveChild).toHaveAccessibleDescription(
    "Included in Save here: " + parent + ".",
  );
  console.log("Parent rule removed; checking child and parent delivery");
  const held = await file(
    binary,
    a,
    "Garden inventory includes six rose varieties",
  );
  const sent = await file(
    binary,
    a,
    "A prism was added to the telescope",
    child,
  );
  await Promise.all([verifyCopy(b, sent), checkAbsent(b, held)]);
  await verifyCopy(b, seed);
  async function inspect(node, record) {
    await openMap(node);
    await node.page
      .locator(".mx-list")
      .getByText(record.record.content)
      .click();
    await button(node.page, "View source trail").click();
    await expect(button(node.page, "Check local access")).toBeVisible();
    return node.page.getByRole("region", { name: "Network sharing rules" });
  }
  const outgoing = await inspect(a, sent);
  await button(outgoing, "Check network sharing").click();
  await expect(outgoing).toContainText(child + " · Read and copy offered");
  await expect(outgoing).toContainText(a.peer);
  await button(outgoing, /Review sharing with/).click();
  const federation = a.page.getByRole("dialog", { name: "Federation" });
  await expect(
    federation.getByRole("heading", { name: /Review sharing with/ }),
  ).toContainText(a.peer);
  await expect(field("copy", child)).toBeChecked();
  await expect(field("read", parent)).toHaveCount(0);
  await button(federation, "Return to source trail").click();
  await expect(button(outgoing, "Check network sharing")).toBeFocused();
  await expect(a.page.locator(".mx-trail")).toContainText(sent.record.content);
  const excluded = await inspect(a, held);
  await button(excluded, "Check network sharing").click();
  await expect(excluded).toContainText("No matching domain rule.");
  await expect(excluded).not.toContainText(child);
  const received = await inspect(b, sent);
  await expect(received).toHaveCount(0);
  await expect(
    b.page.getByRole("region", { name: "Copy origin" }),
  ).toContainText(sent.record.id);
  console.log(
    "PASS: overlapping offers, source trail rules and retained copies",
  );
}
