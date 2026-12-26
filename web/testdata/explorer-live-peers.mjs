import assert from "node:assert/strict";
import { expect } from "@playwright/test";
import {
  api,
  mcp,
  pair,
  file,
  openMap,
  localID,
  waitForRecord,
  verifyCopy,
  checkAbsent,
} from "./explorer-live-flow.mjs";

// Compare durable choices, not short-lived route diagnostics or timestamps.
async function saved(n) {
  const { local_chain_id, connections } = await api(n, "fedConnections");
  assert.equal(connections.length, 1);
  const {
    remote_chain_id,
    peer_agent_id,
    local_role,
    status,
    expired,
    sharing_paused,
    max_clearance,
    allowed_domains,
    endpoint,
  } = connections[0];
  assert.ok(peer_agent_id && local_role && local_chain_id);
  assert.equal(remote_chain_id, n.peer);
  assert.equal(status, "active");
  assert.equal(expired, false);
  const policy = await api(n, "fedPermissionsGet", n.peer, false);
  assert.equal(policy.local_paused, sharing_paused);
  const { publish_domains, subscribe_domains } = await api(
    n,
    "fedSyncGet",
    n.peer,
  );
  return {
    local_chain_id,
    remote_chain_id,
    peer_agent_id,
    local_role,
    sharing_paused,
    max_clearance,
    allowed_domains,
    endpoint,
    permissions: policy.local_permissions,
    publish_domains,
    subscribe_domains,
  };
}

async function backup(n, records, excluded) {
  const body = await n.page.evaluate(async () => {
    const response = await fetch("/v1/dashboard/export", { cache: "no-store" });
    if (!response.ok) throw Error("Export failed: " + response.status);
    return response.text();
  });
  assert.ok(!body.includes(excluded));
  const rows = body
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  assert.equal(rows.length, records.length);
  for (const source of records) {
    const row = rows.find((r) => r.memory_id === localID(source));
    assert.equal(row?.synced_copy?.content, source.record.content);
    assert.deepEqual(row.copy_origin, {
      chain_id: source.chain_id,
      memory_id: source.record.id,
    });
  }
}

export async function exercisePeerUpgrade(
  a,
  b,
  older,
  current,
  recover,
  restart,
) {
  await pair(a, b);
  const topic = a.domain + ".deliveries",
    readOnly = a.domain + ".planning";
  const seed = async (domain, content) => {
    const result = await mcp(older, a, "sage_remember", {
      content,
      domain,
      type: "fact",
      confidence: 0.97,
    });
    assert.ok(result.committed && result.memory_id);
    return result.memory_id;
  };
  const initial = await seed(topic, "The sample shipment arrived on Monday.");
  const excluded = "The planning draft is available for lookup only.";
  const draft = await seed(readOnly, excluded);
  // The transaction can commit before the personal voter has made its topic
  // available in the dashboard. Wait for both grants to be reviewable.
  await expect
    .poll(
      async () => {
        const { domains } = await api(a, "fedShareableDomains");
        return domains.filter((d) => d.can_share).map((d) => d.domain);
      },
      { timeout: 30000 },
    )
    .toEqual(expect.arrayContaining([topic, readOnly]));
  await api(a, "fedPermissionsSet", a.peer, [
    { domain: topic, read: true, copy: true },
    { domain: readOnly, read: true, copy: false },
  ]);
  await api(b, "fedSyncSet", b.peer, [topic]);
  const copyID = localID({ chain_id: b.peer, record: { id: initial } });
  await expect
    .poll(
      async () =>
        (
          await api(b, "fetchMemories", { domain: topic, status: "active" })
        ).memories?.some((r) => r.memory_id === copyID),
      { timeout: 65000 },
    )
    .toBe(true);
  assert.equal((await api(a, "fedPause", a.peer, true)).paused, true);
  const source = await saved(a),
    receiver = await saved(b);
  assert.ok(source.sharing_paused && !receiver.sharing_paused);
  assert.deepEqual(source.publish_domains, [topic]);
  assert.deepEqual(receiver.subscribe_domains, [topic]);
  assert.equal(source.permissions.length, 2);
  console.log("v11 pair saved one copy, one lookup-only topic and a pause");

  await recover(b, older);
  assert.deepEqual(await saved(b), receiver);
  await recover(a, older);
  assert.deepEqual(await saved(a), source);
  const first = await waitForRecord(a, initial);
  const lookup = await waitForRecord(a, draft);
  assert.equal(lookup.record.content, excluded);
  await verifyCopy(b, first);
  await backup(b, [first], excluded);
  const held = await file(
    current,
    a,
    "The next shipment arrived during the pause.",
    topic,
  );
  await checkAbsent(b, held);
  console.log("Both restored nodes kept their identities, choices and pause");

  await openMap(a);
  const button = (name) => a.page.getByRole("button", { name, exact: true });
  await button("Connect agent").click({ timeout: 10000 });
  await a.page
    .getByRole("button", { name: /Pair independent SAGE networks/ })
    .click();
  const resume = a.page.getByRole("button", { name: /^Resume sharing with / });
  await resume.click({ timeout: 15000 });
  const dialog = a.page.getByRole("alertdialog");
  await expect(dialog).toContainText("filed during the pause");
  await dialog.getByText("Keep paused", { exact: true }).click();
  assert.deepEqual(await saved(a), source);
  await resume.click();
  await dialog.getByRole("button", { name: "Resume sharing" }).click();
  await expect(
    a.page.getByRole("button", { name: /^Pause sharing with / }),
  ).toBeVisible();
  await verifyCopy(b, held);
  await restart(b);
  await restart(a);
  assert.deepEqual(await saved(a), { ...source, sharing_paused: false });
  assert.deepEqual(await saved(b), receiver);
  await verifyCopy(b, first);
  await verifyCopy(b, held);
  await backup(b, [first, held], excluded);
  console.log(
    "PASS: explicit resume, catch-up, origin-aware export and paired restart",
  );
}
