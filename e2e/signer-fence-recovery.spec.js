import { test, expect } from "@playwright/test";
import { readFileSync } from "node:fs";
import path from "node:path";

const STATIC_ROOT = path.resolve("web/static");
const SIGNER_KEY = "5c9ea6448b3caf58" + "a".repeat(48);
const TX_HASH = "158107F5AA11BB22CC33DD44EE55FF6677889900AABBCCDDEEFF00112233445566";
const AXE_PATH =
  process.env.SAGE_AXE_PATH || path.resolve("node_modules/axe-core/axe.min.js");

function fenceRow(overrides = {}) {
  return {
    signer: `${SIGNER_KEY.slice(0, 16)}…`,
    signer_public_key: SIGNER_KEY,
    tx_hash: TX_HASH,
    nonce: "1788345425350495656",
    held_seconds: 3720,
    attempts: 214,
    cause: "restored_from_durable_intent",
    resolution: "proof_or_operator",
    last_cause: "no_proof",
    last_detail: "neither proof holds yet: the transaction is not in a committed block",
    ...overrides,
  };
}

function healthWithFences(rows, { peers = 0, lastResolution = null } = {}) {
  return {
    version: "12.0.0-rc.1",
    status: "healthy",
    memories: { total: 5, committed: 5 },
    chain: {
      chain_id: "sage-signer-fence-test",
      block_height: 7,
      block_time: new Date().toISOString(),
      peers,
      peer_list: Array.from({ length: peers }, (_, index) => ({
        node_info: { id: `peer-${index + 1}`, moniker: `peer-${index + 1}` },
      })),
      voting_power: "1",
      moniker: "local-test",
      catching_up: false,
      app_hash: "AB".repeat(32),
    },
    embedder: { provider: "hash", online: true, semantic: false },
    encrypted: false,
    signer_fences: {
      active: rows.length,
      oldest_age_seconds: rows.length ? 3720 : 0,
      explanation:
        "one or more signing keys are waiting for proof of an earlier submission's fate; " +
        "nothing was signed or sent for the requests they refused.",
      signers: rows,
      ...(lastResolution ? { last_resolution: lastResolution } : {}),
    },
  };
}

async function openSignerSettings(page, initialHealth, fenceRequest = async () => null) {
  const state = {
    health: initialHealth,
    calls: [],
    fenceRequests: [],
  };
  await page.addInitScript(() => {
    localStorage.setItem("sage-help-dismissed", "1");
  });

  await page.route("**/*", async (route) => {
    const request = route.request();
    const { hostname, pathname } = new URL(request.url());
    if (hostname !== "sage.test") return route.abort();

    if (pathname.startsWith("/ui/")) {
      const relative = pathname.slice("/ui/".length) || "index.html";
      const file = path.resolve(STATIC_ROOT, relative);
      if (!file.startsWith(STATIC_ROOT)) return route.abort();
      return route.fulfill({
        path: file,
        contentType: pathname.endsWith("/ui/") ? "text/html" : undefined,
      });
    }

    if (pathname === "/v1/dashboard/auth/check") {
      return route.fulfill({ json: { auth_required: false, authenticated: true } });
    }
    if (pathname === "/v1/dashboard/health") {
      return route.fulfill({ json: state.health });
    }
    if (pathname === "/v1/dashboard/settings/onboarding") {
      return route.fulfill({ json: { done: true } });
    }
    if (pathname === "/v1/dashboard/embeddings/status") {
      return route.fulfill({
        json: { provider: "hash", need_reembed: 0, unreadable: 0, errored: 0 },
      });
    }
    if (pathname === "/v1/mcp-config") return route.fulfill({ json: {} });
    if (pathname === "/v1/dashboard/network/agents") {
      return route.fulfill({ json: { agents: [] } });
    }
    if (pathname === "/v1/dashboard/memory/graph") {
      return route.fulfill({ json: { nodes: [], edges: [] } });
    }
    if (pathname === "/v1/dashboard/events") return route.abort();
    if (
      pathname === "/v1/dashboard/signer-fence/lift" ||
      pathname === "/v1/dashboard/signer-fence/abandon"
    ) {
      const kind = pathname.endsWith("/lift") ? "lift" : "abandon";
      const body = request.postDataJSON();
      state.fenceRequests.push({ kind, body });
      const response = await fenceRequest(kind, body, state);
      return route.fulfill(
        response ?? {
          status: 409,
          json: {
            error: "no proof of this transaction's fate yet",
            detail: "neither proof holds yet",
          },
        },
      );
    }
    if (pathname.startsWith("/v1/")) {
      state.calls.push({ method: request.method(), pathname, body: request.postData() });
      return route.fulfill({ json: {} });
    }
    return route.abort();
  });

  await page.goto("http://sage.test/ui/#/settings");
  await expect(page.getByRole("heading", { name: "System Status" })).toBeVisible();
  return state;
}

test("held signing keys offer proof checks and in-app recovery without terminal instructions", async ({
  page,
}) => {
  const restored = fenceRow();
  const live = fenceRow({
    signer: "916058bf00112233…",
    signer_public_key: "916058bf00112233" + "b".repeat(48),
    tx_hash: "ABCDEF0123456789",
    nonce: undefined,
    held_seconds: 45,
    attempts: 2,
    cause: "transport",
    resolution: "reconciling",
    last_cause: "transport",
    last_detail: "dial tcp 127.0.0.1:26657: connect: connection refused",
  });

  await openSignerSettings(page, healthWithFences([restored, live]));

  await expect(page.getByText("Signing key on hold")).toBeVisible();
  await expect(page.getByText(/Waiting on proof/)).toBeVisible();
  await expect(page.getByText(/Reconciling/)).toBeVisible();
  await expect(page.getByRole("button", { name: "Check chain & lift" })).toHaveCount(2);
  await expect(page.getByRole("button", { name: "Resolve without proof…" })).toHaveCount(1);
  await expect(page.getByText(/sage-gui fence list/)).toHaveCount(0);
});

test("a proof check reports no proof yet and keeps recovery available", async ({ page }) => {
  let liftedRequests = 0;
  await openSignerSettings(page, healthWithFences([fenceRow()]), async (kind) => {
    if (kind !== "lift") throw new Error(`unexpected fence request: ${kind}`);
    liftedRequests += 1;
    return {
      status: 409,
      json: {
        error: "no proof of this transaction's fate yet",
        detail: "neither proof holds yet: the transaction is not in a committed block",
      },
    };
  });

  await page.getByRole("button", { name: "Check chain & lift" }).click();
  await expect(page.getByRole("status")).toContainText(
    "No proof is available yet. no proof of this transaction's fate yet: neither proof holds yet",
  );
  expect(liftedRequests).toBe(1);
  await expect(page.getByRole("button", { name: "Resolve without proof…" })).toBeVisible();
});

test("the no-proof dialog requires the reason and payload acknowledgement and returns focus on Escape", async ({
  page,
}) => {
  await openSignerSettings(page, healthWithFences([fenceRow()]));
  const opener = page.getByRole("button", { name: "Resolve without proof…" });
  await opener.click();

  const dialog = page.getByRole("dialog", { name: "Release signing key without a proof?" });
  await expect(dialog).toBeVisible();
  const release = dialog.getByRole("button", { name: "Release signing key" });
  await expect(release).toBeDisabled();
  await dialog.getByRole("textbox", { name: "Why are you making this decision?" })
    .fill("The interrupted action was a duplicate and can be retried.");
  await expect(release).toBeDisabled();
  await dialog.getByRole("checkbox").check();
  await expect(release).toBeEnabled();

  await page.keyboard.press("Escape");
  await expect(dialog).toHaveCount(0);
  await expect(opener).toBeFocused();
});

test("abandon sends every acknowledgement and refreshes to the recorded operator resolution", async ({
  page,
}) => {
  let abandonRequest = null;
  const row = fenceRow();
  await openSignerSettings(
    page,
    healthWithFences([row], { peers: 1 }),
    async (kind, body, state) => {
      if (kind !== "abandon") throw new Error(`unexpected fence request: ${kind}`);
      abandonRequest = body;
      state.health = healthWithFences([], {
        peers: 1,
        lastResolution: {
          mode: "abandoned:operator_dashboard",
          signer: row.signer,
          tx_hash: row.tx_hash,
          nonce: row.nonce,
          held_seconds: row.held_seconds,
          at: new Date().toISOString(),
          detail: "operator note: duplicate retry",
        },
      });
      return {
        status: 200,
        json: { abandoned: true, signer: row.signer, recorded: "decision recorded" },
      };
    },
  );

  await page.getByRole("button", { name: "Resolve without proof…" }).click();
  const dialog = page.getByRole("dialog", { name: "Release signing key without a proof?" });
  await dialog.getByRole("textbox", { name: "Why are you making this decision?" })
    .fill("  The interrupted action was a duplicate and can be retried.  ");
  const checkboxes = dialog.getByRole("checkbox");
  await expect(checkboxes).toHaveCount(2);
  const release = dialog.getByRole("button", { name: "Release signing key" });
  await checkboxes.nth(0).check();
  await expect(release).toBeDisabled();
  await checkboxes.nth(1).check();
  await expect(release).toBeEnabled();
  await release.click();

  await expect(dialog).toHaveCount(0);
  await expect(page.getByText("Signing key on hold")).toHaveCount(0);
  await expect(page.getByText(/Resolved without a proof/)).toBeVisible();
  await expect(page.getByText(/operator note: duplicate retry/)).toBeVisible();
  expect(abandonRequest).toEqual({
    signer: SIGNER_KEY,
    reason: "The interrupted action was a duplicate and can be retried.",
    acknowledge_payload_loss: true,
    peer_redelivery_acknowledged: true,
  });
});

test("a server-observed peer requires the second acknowledgement before retrying abandon", async ({
  page,
}) => {
  const requests = [];
  const row = fenceRow();
  await openSignerSettings(
    page,
    healthWithFences([row], { peers: 0 }),
    async (kind, body, state) => {
      if (kind !== "abandon") throw new Error(`unexpected fence request: ${kind}`);
      requests.push(body);
      if (requests.length === 1) {
        return {
          status: 409,
          json: {
            error: "the fence was not abandoned",
            detail: "1 peer(s) are connected, so this transaction can still be delivered back to this node",
            evidence: { peers: 1, peer_redelivery_acknowledged: false },
          },
        };
      }
      state.health = healthWithFences([], {
        lastResolution: {
          mode: "abandoned:operator_dashboard",
          signer: row.signer,
          tx_hash: row.tx_hash,
          nonce: row.nonce,
          held_seconds: row.held_seconds,
          at: new Date().toISOString(),
        },
      });
      return { status: 200, json: { abandoned: true, signer: row.signer } };
    },
  );

  await page.getByRole("button", { name: "Resolve without proof…" }).click();
  const dialog = page.getByRole("dialog", { name: "Release signing key without a proof?" });
  await dialog.getByRole("textbox", { name: "Why are you making this decision?" })
    .fill("The duplicate attempt is safe to retry.");
  await dialog.getByRole("checkbox").first().check();
  await dialog.getByRole("button", { name: "Release signing key" }).click();
  await expect(dialog.getByRole("alert")).toContainText("1 peer(s) are connected");
  await expect(dialog.getByRole("checkbox")).toHaveCount(2);
  await expect(dialog.getByRole("button", { name: "Release signing key" })).toBeDisabled();

  await dialog.getByRole("checkbox").nth(1).check();
  await dialog.getByRole("button", { name: "Release signing key" }).click();
  await expect(dialog).toHaveCount(0);
  expect(requests).toHaveLength(2);
  expect(requests[0].peer_redelivery_acknowledged).toBe(false);
  expect(requests[1].peer_redelivery_acknowledged).toBe(true);
});

test("fence recovery controls and dialog have no critical or serious axe violations", async ({
  page,
}) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await openSignerSettings(page, healthWithFences([fenceRow()], { peers: 1 }));
  await page.getByRole("button", { name: "Resolve without proof…" }).click();
  await expect(
    page.getByRole("dialog", { name: "Release signing key without a proof?" }),
  ).toBeVisible();
  await page.addScriptTag({ content: readFileSync(AXE_PATH, "utf8") });

  for (const theme of ["dark", "light"]) {
    await page.evaluate((nextTheme) => {
      if (nextTheme === "light") {
        document.documentElement.setAttribute("data-theme", "light");
      } else {
        document.documentElement.removeAttribute("data-theme");
      }
    }, theme);
    const violations = await page.evaluate(async () => {
      const result = await window.axe.run(document, {
        runOnly: { type: "tag", values: ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa"] },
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
    expect(violations, `axe ${theme} violations`).toEqual([]);
  }
});
