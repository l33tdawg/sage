import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import {
  createHash,
  createPrivateKey,
  createPublicKey,
  randomBytes,
  sign as signEd25519,
} from "node:crypto";
import { readFileSync } from "node:fs";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
import { expect } from "@playwright/test";
import { api, mcp, openMap } from "./explorer-live-flow.mjs";

function signedRestClient(node, keyPath) {
  const raw = readFileSync(keyPath);
  assert.ok(
    raw.length === 32 || raw.length === 64,
    `expected a 32- or 64-byte Ed25519 key at ${keyPath}`,
  );
  const seed = raw.subarray(0, 32);
  const privateKey = createPrivateKey({
    key: Buffer.concat([
      Buffer.from("302e020100300506032b657004220420", "hex"),
      seed,
    ]),
    format: "der",
    type: "pkcs8",
  });
  const publicKey = createPublicKey(privateKey)
    .export({ format: "der", type: "spki" })
    .subarray(-32);
  const agentID = publicKey.toString("hex");

  return {
    agentID,
    async request(method, path, body) {
      const verb = method.toUpperCase();
      const bodyText = body === undefined ? "" : JSON.stringify(body);
      const timestamp = BigInt(Math.floor(Date.now() / 1000));
      const timestampBytes = Buffer.alloc(8);
      timestampBytes.writeBigInt64BE(timestamp);
      const nonce = randomBytes(8);
      const digest = createHash("sha256")
        .update(`${verb} ${path}\n${bodyText}`)
        .digest();
      const signature = signEd25519(
        null,
        Buffer.concat([digest, timestampBytes, nonce]),
        privateKey,
      );
      const headers = {
        "X-Agent-ID": agentID,
        "X-Signature": signature.toString("hex"),
        "X-Timestamp": timestamp.toString(),
        "X-Nonce": nonce.toString("hex"),
      };
      if (body !== undefined) headers["Content-Type"] = "application/json";
      const response = await fetch(node.origin + path, {
        method: verb,
        headers,
        ...(body === undefined ? {} : { body: bodyText }),
      });
      const data = await response.json().catch(() => ({}));
      return { status: response.status, data };
    },
  };
}

async function exerciseLegacyPipeRest(n, to, sender, receiver) {
  const senderRest = signedRestClient(
    n,
    n.env.SAGE_VENDORED_AGENT_KEY_FILE,
  );
  const receiverRest = signedRestClient(
    n,
    join(n.home, "agents/review/agent.key"),
  );
  assert.equal(receiverRest.agentID, to);

  const payload = "Legacy REST compatibility request";
  const result = "Legacy REST compatibility result";
  const sendBody = {
    to_agent: to,
    intent: "Legacy REST compatibility",
    payload,
    ttl_minutes: 30,
    idempotency_key: "legacy-rest-compat",
  };
  const sent = await senderRest.request("POST", "/v1/pipe/send", sendBody);
  assert.equal(sent.status, 201, JSON.stringify(sent.data));
  assert.equal(sent.data.status, "pending");
  assert.equal(sent.data.idempotent_replay, false);
  assert.match(sent.data.pipe_id, /^msg-/);
  const id = sent.data.pipe_id;

  const replayed = await senderRest.request(
    "POST",
    "/v1/pipe/send",
    sendBody,
  );
  assert.equal(replayed.status, 200, JSON.stringify(replayed.data));
  assert.equal(replayed.data.pipe_id, id);
  assert.equal(replayed.data.idempotent_replay, true);

  const pendingInbox = await receiverRest.request(
    "GET",
    "/v1/pipe/inbox?limit=20",
  );
  assert.equal(pendingInbox.status, 200, JSON.stringify(pendingInbox.data));
  const pendingRows = pendingInbox.data.items.filter(
    (item) => item.pipe_id === id,
  );
  assert.equal(pendingRows.length, 1);
  assert.equal(pendingRows[0].payload, payload);
  assert.equal(pendingRows[0].payload_authority, "request_only");
  assert.equal(pendingRows[0].from_agent, senderRest.agentID);

  const turn = await receiver("sage_turn", {
    topic: "Legacy REST compatibility pointer",
  });
  assert.ok(turn.message_inbox_unread_count >= 1);
  for (const key of ["pipe_inbox", "pipe_results", "messages"]) {
    assert.equal(turn[key], undefined);
  }
  assert.ok(!JSON.stringify(turn).includes(payload));

  const claim = await receiverRest.request(
    "PUT",
    `/v1/pipe/${encodeURIComponent(id)}/claim?claimant_session_id=legacy-rest-compat`,
  );
  assert.equal(claim.status, 200, JSON.stringify(claim.data));
  assert.equal(claim.data.status, "claimed");
  assert.equal(claim.data.claimant_session_id, "legacy-rest-compat");

  const completed = await receiverRest.request(
    "PUT",
    `/v1/pipe/${encodeURIComponent(id)}/result`,
    { result, claimant_session_id: "legacy-rest-compat" },
  );
  assert.equal(completed.status, 200, JSON.stringify(completed.data));
  assert.equal(completed.data.status, "completed");

  const status = await senderRest.request(
    "GET",
    `/v1/pipe/${encodeURIComponent(id)}`,
  );
  assert.equal(status.status, 200, JSON.stringify(status.data));
  assert.equal(status.data.status, "completed");
  assert.equal(status.data.result, result);
  assert.equal(status.data.result_authority, "data_only");
  assert.equal(status.data.claimed_by, receiverRest.agentID);

  const results = await senderRest.request("GET", "/v1/pipe/results?limit=20");
  assert.equal(results.status, 200, JSON.stringify(results.data));
  const resultRows = results.data.items.filter((item) => item.pipe_id === id);
  assert.equal(resultRows.length, 1);
  assert.equal(resultRows[0].result, result);
  assert.equal(resultRows[0].payload, "");
  assert.equal(resultRows[0].authority, "data_only");
  assert.equal(resultRows[0].replied_by, receiverRest.agentID);

  const canonicalStatus = await sender("sage_message_status", {
    message_id: id,
  });
  assert.equal(canonicalStatus.workflow_status, "completed");
  const retained = await sender("sage_inbox");
  assert.ok(retained.retained_reply_count >= 1);
  console.log(
    "PASS: legacy pipe REST send, idempotent retry, claim, result and results share the canonical queue",
  );
}

// Both peers belong to the temporary home created by explorer-live.mjs.
// Only the local agent process accepts and completes a request.
export async function exerciseMessages(n, binary, restart, older, sdk) {
  const sender = (name, args = {}) => mcp(binary, n, name, args);
  const receiver = (
    name,
    args = {},
    afterClaim,
    client = binary,
    legacyReply = false,
  ) =>
    mcp(
      client,
      n,
      name,
      args,
      {
        SAGE_PROVIDER: "codex",
        SAGE_PROJECT: "review",
        SAGE_IDENTITY_PATH: join(n.home, "agents/review/agent.key"),
      },
      afterClaim,
      legacyReply,
    );
  await sender("sage_status");
  await receiver("sage_status");
  const pending = (await api(n, "fetchAppV23Access")).agents.filter(
    (a) => a.needs_approval,
  );
  assert.equal(pending.length, 1);
  const { agent_id: to, enrollment_revision } = pending[0];
  await api(
    n,
    "updateAppV23AgentPolicy",
    to,
    {
      role: "member",
      profile: "standard",
      clearance: 1,
      capabilities: 0,
      home_domain: "review-home",
    },
    enrollment_revision,
  );
  const button = (name) => n.page.getByRole("button", { name, exact: true });
  const dialog = () => n.page.locator("dialog.mx-evidence");
  const lookup = () => dialog().getByRole("searchbox");
  if (sdk) {
    const here = fileURLToPath(new URL(".", import.meta.url));
    const python = join(here, "../../sdk/python");
    const run = async (src, phase) => {
      const { stdout } = await promisify(execFile)(
        process.env.SAGE_TEST_PYTHON || join(python, ".venv/bin/python"),
        ["-I", "-B", join(here, "explorer-live-sdk.py"), src, phase, to],
        { cwd: n.home, env: n.env, timeout: 30000 },
      );
      return JSON.parse(stdout);
    };
    const current = join(python, "src");
    const first = await run(sdk, "send");
    console.log("Python SDK", first.sdk_version, "receipt:", first.outcome);
    const { id } = await run(current, "recover");
    assert.equal(id, first.id);
    await openHistory();
    await lookup().fill(id);
    const row = () => dialog().locator("details").filter({ hasText: id });
    await expect(row().locator("summary")).toContainText("pending");
    await restart(n);
    assert.equal((await run(current, "reply")).id, id);
    assert.equal((await run(sdk, "verify")).id, id);
    await openHistory();
    await expect(dialog().locator(".mx-totals")).toContainText("1 retained");
    await expect(row().locator("summary")).toContainText("completed");
    await row().locator("summary").click();
    await expect(row()).toContainText("Observatory sample 121");
    await expect(row()).toContainText("Sample accepted 121");
    await button("Inspect completion").click();
    await expect(row().locator(".mx-completion")).toContainText(
      "Claimed by · " + to,
    );
    const timed = await run(sdk, "timed");
    assert.notEqual(timed.id, id);
    assert.equal((await run(current, "fresh")).id, timed.id);
    await openHistory();
    await expect(dialog().locator(".mx-totals")).toContainText("3 retained");
    await expect(dialog().locator("details")).toHaveCount(3);
    await expect(row()).toHaveCount(1);
    console.log(
      "PASS: Python SDK recovery, reply attribution and one entry per durable or timed send",
    );
    return;
  }
  const noteText = "Disposable review notice";
  const question = "What was the sample total?";
  const answer = "The sample total was 417.";
  async function openHistory() {
    await openMap(n);
    await button("Search messages").click();
    await expect(lookup()).toBeVisible();
  }
  await openHistory();
  const activityLog = n.page.locator(".mx-live-feed");
  await expect(activityLog.locator(".mx-live-state")).toHaveText("Live activity");
  await button("New note").click();
  const note = n.page.locator(".mx-note");
  await note.getByLabel("Recipient").selectOption(to);
  await note.locator("textarea").fill(noteText);
  await button("Review note").click();
  await expect(note).toContainText(to);
  await button("Send note").click();
  await expect(note).toContainText("Note queued");
  await expect(activityLog.locator("ol")).toContainText("Message queued");
  await expect(activityLog).not.toContainText(noteText);
  await button("Find in history").click();
  await expect(lookup()).toHaveValue(/^pipe-/);
  const noteID = await lookup().inputValue();
  await expect(dialog().locator("summary")).toContainText("pending");
  const inbox = async (id) =>
    (await receiver("sage_inbox")).items.find((i) => i.message_id === id);
  assert.equal((await inbox(noteID))?.requires_reply, false);
  await receiver("sage_message_close", {
    message_id: noteID,
    reason: "Synthetic notification reviewed",
  });
  console.log(
    "Operator note reached the intended local inbox and closed without a reply",
  );

  const request = {
    to,
    payload: question,
    idempotency_key: "live-sample",
  };
  const sent = await sender("sage_message_send", request);
  const message_id = sent.message_id;
  assert.ok(message_id);
  assert.notEqual(message_id, noteID);
  await expect(activityLog.locator("ol")).toContainText("Local message sent");
  await expect(activityLog).not.toContainText(question);
  await expect(activityLog).not.toContainText(message_id);
  const status = async (workflow, read) => {
    const s = await sender("sage_message_status", { message_id });
    assert.equal(s.transport_status, "delivered");
    assert.equal(s.workflow_status, workflow);
    assert.equal(s.read_status, read);
    assert.equal(s.result, undefined);
  };
  assert.equal((await inbox(message_id))?.requires_reply, false);
  await status("pending", "not_confirmed");
  const row = () => dialog().locator("details").filter({ hasText: message_id });
  await n.page.keyboard.press("Escape");
  await activityLog.locator(".mx-live-toggle").click();
  await activityLog.getByRole("button", { name: /Search near this time · Local message sent/ }).first().click();
  const windowFilter = dialog().getByRole("checkbox", { name: /Sent within 5 minutes/ });
  await expect(windowFilter).toBeChecked();
  await expect(row().locator("summary")).toContainText("pending");
  await status("pending", "not_confirmed");
  await windowFilter.uncheck();
  await lookup().fill(message_id);
  await expect(row().locator("summary")).toContainText("pending", {
    timeout: 20000,
  });
  await row().locator("summary").click();
  await expect(row()).toContainText(question);
  await status("pending", "not_confirmed");
  await row().locator("summary").click();
  await expect(row().locator("summary")).toBeFocused();
  console.log(
    "Passive inbox and dashboard review left the pending message unclaimed",
  );
  await receiver("sage_message_claim", { message_id }, async (item) => {
    assert.equal(item.requires_reply, true);
    assert.equal(item.read_status, "confirmed");
    await status("claimed", "confirmed");
    await expect(row().locator("summary")).toContainText("claimed", {
      timeout: 20000,
    });
    await expect(row().locator("summary")).toBeFocused();
    console.log("Claim and exact read receipt verified before reply");
    return answer;
  });
  await status("completed", "confirmed");
  await expect(row().locator("summary")).toContainText("completed", {
    timeout: 20000,
  });
  await expect(row().locator("summary")).toBeFocused();

  async function verify() {
    await dialog().getByLabel("Delivery status").selectOption("completed");
    for (const id of [message_id, noteID]) {
      await lookup().fill(id);
      const detail = dialog().locator("details").filter({ hasText: id });
      await expect(detail).toHaveCount(1);
      await detail.locator("summary").click();
      await expect(detail).toContainText(
        id === message_id ? question : noteText,
      );
      await detail.getByRole("button", { name: "Inspect completion" }).click();
      const evidence = detail.locator(".mx-completion");
      await expect(evidence).toContainText("Local message history");
      if (id === message_id) {
        await expect(detail).toContainText(answer);
        await expect(evidence).toContainText("Claimed by · " + to);
      } else {
        await expect(evidence).toContainText("Closed without reply");
        await expect(detail).not.toContainText(answer);
      }
      await detail.locator("summary").click();
    }
    await expect(dialog().locator(".mx-totals")).toContainText("2 retained");
  }
  await verify();
  // Keep the actual EventSource and its open evidence alive through a
  // daemon stop. Closing the page first would hide stale private details.
  await lookup().fill(message_id);
  await row().locator("summary").click();
  await button("Inspect completion").click();
  await expect(row().locator(".mx-completion")).toContainText(to);
  await button("Pause updates").click();
  const feed = n.page.locator('[data-tour="scope"]');
  await expect(feed).toContainText("Live updates on");
  const retry = dialog().getByRole("button", { name: "Try again" });
  const before = await n.page.evaluate(() => performance.timeOrigin);
  const start = performance.now();
  await restart(
    n,
    async () => {
      await expect(feed).toContainText("Live updates disconnected");
      await expect(dialog().getByRole("alert")).toBeVisible();
      await expect(dialog().locator("details")).toHaveCount(0);
      for (const text of [question, answer, message_id, to])
        await expect(dialog()).not.toContainText(text);
      const elapsed = Math.round(performance.now() - start);
      assert.ok(elapsed < 10000, "Evidence remained until the periodic check");
      console.log(
        "Paused evidence withdrawn within",
        elapsed,
        "ms of stopping the node",
      );
      const failed = n.page.waitForEvent("requestfailed", {
        predicate: (req) => req.url().includes("/dashboard/pipeline?"),
      });
      await retry.press("Enter");
      await failed;
      await expect(retry).toBeVisible();
      await expect(dialog()).not.toContainText(answer);
    },
    { keepPage: true },
  );
  await expect(feed).toContainText("Live updates on", { timeout: 45000 });
  assert.equal(await n.page.evaluate(() => performance.timeOrigin), before);
  await expect(dialog().locator("details")).toHaveCount(0);
  await retry.press("Enter");
  await expect(lookup()).toHaveValue(message_id);
  await expect(dialog().getByLabel("Delivery status")).toHaveValue("completed");
  await expect(button("Resume updates")).toBeVisible();
  await expect(row().locator("summary")).toContainText("completed");
  await expect(dialog().locator(".mx-completion")).toHaveCount(0);
  await row().locator("summary").click();
  await button("Inspect completion").click();
  await expect(row().locator(".mx-completion")).toContainText(to);
  await expect(row()).toContainText(answer);
  console.log(
    "Reconnected in the same tab and verified the original completion again",
  );
  await restart(n);
  await openHistory();
  await status("completed", "confirmed");
  await verify();
  console.log("PASS: distinct reply and no-reply evidence survived restart");

  if (older) {
    const previous = (name, args = {}) => mcp(older, n, name, args);
    const replay = await previous("sage_message_send", request);
    assert.equal(replay.message_id, message_id);
    await status("completed", "confirmed");
    const payload = "Which synthetic station collected the sample?";
    const result = "Synthetic station 506";
    const legacy = await previous("sage_pipe", { to, payload });
    assert.ok(legacy.pipe_id);
    assert.notEqual(legacy.pipe_id, message_id);
    assert.equal(legacy.status, "pending");
    assert.ok(legacy.expires_at);
    const id = legacy.pipe_id;
    const checkTurn = (turn, count) => {
      assert.equal(turn.message_inbox_unread, count > 0);
      assert.equal(turn.message_inbox_unread_count, count);
      for (const key of ["pipe_inbox", "pipe_results", "messages"])
        assert.equal(turn[key], undefined);
      for (const body of [question, answer, payload, result])
        assert.ok(!JSON.stringify(turn).includes(body));
    };
    for (const client of [older, binary]) {
      checkTurn(
        await receiver(
          "sage_turn",
          { topic: "Synthetic compatibility" },
          undefined,
          client,
        ),
        1,
      );
      const { items } = await receiver("sage_inbox", {}, undefined, client);
      assert.deepEqual(
        items.map((item) => item.message_id),
        [id],
      );
      assert.equal(items[0].requires_reply, false);
    }
    assert.equal(
      (await sender("sage_message_status", { message_id: id })).workflow_status,
      "pending",
    );
    console.log("Both clients observed one pending request without claiming it");
    const receipt = await receiver(
      "sage_message_claim",
      { message_id: id },
      async (item) => {
        assert.equal(item.requires_reply, true);
        return result;
      },
      older,
      true,
    );
    assert.equal(receipt.status, "completed");
    assert.equal(receipt.scope, "local");
    for (const client of [previous, sender]) {
      checkTurn(
        await client("sage_turn", { topic: "Synthetic compatibility" }),
        0,
      );
      assert.equal((await client("sage_inbox")).retained_reply_count, 2);
      const { items } = await client("sage_message_replies");
      assert.equal(items.length, 2);
      for (const [key, text] of [
        [id, result],
        [message_id, answer],
      ]) {
        const reply = items.find((item) => item.message_id === key);
        assert.equal(reply.result, text);
        assert.equal(reply.requires_reply, false);
        assert.equal(reply.replied_by_is_addressee, true);
      }
    }
    await openHistory();
    await dialog().getByLabel("Delivery status").selectOption("completed");
    await expect(dialog().locator(".mx-totals")).toContainText("3 retained");
    await lookup().fill(id);
    const detail = dialog().locator("details").filter({ hasText: id });
    await expect(detail).toHaveCount(1);
    await detail.locator("summary").click();
    await expect(detail).toContainText(payload);
    await expect(detail).toContainText(result);
    console.log(
      "PASS: cross-version replay, legacy reply, passive turns and one dashboard history",
    );
  }
  await exerciseLegacyPipeRest(n, to, sender, receiver);
}
