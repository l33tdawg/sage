import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import test from "node:test";
import {
  EXPECTED_APP_VERSION,
  assertBackupManifest,
  assertLocalSecretsContinuity,
  assertRestoredApplication,
  assertReviewerGroupPolicy,
  checkWarmAppVersion,
} from "./explorer-live-checks.mjs";

const testdataDir = fileURLToPath(new URL(".", import.meta.url));

test("restore checks reject heights below the stopped backup height and non-integer heights", () => {
  const manifest = {
    kind: "sage-complete-stopped-node-backup-v1",
    sage_home: "/tmp/sage-live-test/a",
    data_dir_nested: true,
    app_version: EXPECTED_APP_VERSION,
    persisted_height: 14,
  };
  assert.equal(
    assertBackupManifest(manifest, {
      home: "/tmp/sage-live-test/a",
      expectedVersion: 30,
      preBackupHeight: "12",
      requireVersion: true,
    }),
    14,
  );
  assert.throws(
    () =>
      assertBackupManifest(
        { ...manifest, persisted_height: 11 },
        {
          home: "/tmp/sage-live-test/a",
          expectedVersion: 30,
          preBackupHeight: "12",
          requireVersion: true,
        },
      ),
    /persisted_height/,
  );

  // Restored application at or above persisted_height passes.
  assertRestoredApplication(
    { result: { response: { app_version: "30", last_block_height: "14" } } },
    { expectedVersion: 30, persistedHeight: 14 },
  );
  // Restored height below backup persisted_height must fail.
  assert.throws(
    () =>
      assertRestoredApplication(
        {
          result: { response: { app_version: "30", last_block_height: "13" } },
        },
        { expectedVersion: 30, persistedHeight: 14 },
      ),
    /replay through the stopped backup height/,
  );
  // Non-integer / missing / Infinity heights must fail.
  for (const badHeight of [undefined, null, "", "Infinity", "14.5"]) {
    assert.throws(() =>
      assertRestoredApplication(
        {
          result: {
            response: { app_version: "30", last_block_height: badHeight },
          },
        },
        { expectedVersion: 30, persistedHeight: 14 },
      ),
    );
  }
});

test("upgrade checks reject wrong app versions on warm, manifest, and restored application", () => {
  assert.equal(checkWarmAppVersion("a", 30), true);
  assert.equal(checkWarmAppVersion("a", 29), false);
  assert.throws(
    () => checkWarmAppVersion("a", 31),
    /unexpectedly advanced to app-v31/,
  );

  const baseManifest = {
    kind: "sage-complete-stopped-node-backup-v1",
    sage_home: "/tmp/sage-live-test/a",
    data_dir_nested: true,
    persisted_height: 12,
  };
  // Legacy v11.26.1 fresh genesis may omit app_version when requireVersion is false.
  assert.equal(
    assertBackupManifest(baseManifest, {
      home: "/tmp/sage-live-test/a",
      expectedVersion: 30,
      preBackupHeight: "12",
      requireVersion: false,
    }),
    12,
  );
  // Current binary must include exact app_version.
  assert.throws(() =>
    assertBackupManifest(baseManifest, {
      home: "/tmp/sage-live-test/a",
      expectedVersion: 30,
      preBackupHeight: "12",
      requireVersion: true,
    }),
  );
  // Wrong manifest app_version fails even for legacy backup binaries.
  for (const wrong of [29, 31, null]) {
    assert.throws(() =>
      assertBackupManifest(
        { ...baseManifest, app_version: wrong },
        {
          home: "/tmp/sage-live-test/a",
          expectedVersion: 30,
          preBackupHeight: "12",
          requireVersion: false,
        },
      ),
    );
  }
  // Wrong restored live app_version fails.
  for (const wrong of ["29", "31", undefined]) {
    assert.throws(
      () =>
        assertRestoredApplication(
          {
            result: {
              response: { app_version: wrong, last_block_height: "12" },
            },
          },
          { expectedVersion: 30, persistedHeight: 12 },
        ),
      /expected app-v30/,
    );
  }
});

test("board upgrade continuity check rejects lost reviewer group authority and inactive enrollment", () => {
  const validAccess = () => ({
    group_authority_active: true,
    agents: [
      {
        agent_id: "reviewer-1",
        role: "member",
        home_domain: "review-home",
        needs_approval: false,
        enrollment_active: true,
        needs_reauthorization: false,
        status: "active",
        clearance: 1,
        capabilities: 0,
        profile: "standard",
        enrollment_revision: 2,
        role_revision: 1,
      },
    ],
    groups: [
      {
        group_id: "stock-review",
        member_authority: "read",
        members: ["assignee-1", "reviewer-1"],
        revision: 1,
      },
    ],
  });

  const baseline = assertReviewerGroupPolicy(validAccess(), {
    reviewer: "reviewer-1",
    assignee: "assignee-1",
  });
  assert.deepEqual(baseline, {
    clearance: 1,
    capabilities: 0,
    profile: "standard",
    enrollment: 2,
    role: 1,
    group: 1,
  });

  const brokenCases = [
    ["inactive group_authority_active", (d) => (d.group_authority_active = false)],
    ["missing stock-review group", (d) => (d.groups = [])],
    ["downgraded member_authority", (d) => (d.groups[0].member_authority = "none")],
    ["escalated member_authority", (d) => (d.groups[0].member_authority = "write")],
    ["dropped reviewer from group", (d) => (d.groups[0].members = ["assignee-1"])],
    ["inactive reviewer enrollment", (d) => (d.agents[0].enrollment_active = false)],
    ["reviewer needs reauthorization", (d) => (d.agents[0].needs_reauthorization = true)],
    ["removed reviewer status", (d) => (d.agents[0].status = "removed")],
  ];
  for (const [label, mutate] of brokenCases) {
    const payload = validAccess();
    mutate(payload);
    assert.throws(
      () =>
        assertReviewerGroupPolicy(payload, {
          reviewer: "reviewer-1",
          assignee: "assignee-1",
        }),
      `expected failure for ${label}`,
    );
  }
});

test("SDK send check rejects durable-receipt ValidationError on newer SDKs while allowing legacy 11.26.1-11.26.3 recovery", () => {
  const py = `
import sys
from types import SimpleNamespace
from pydantic import BaseModel, ValidationError

sys.path.insert(0, ${JSON.stringify(testdataDir)})
import explorer_live_sdk as mod

class LegacyReceipt(BaseModel):
    message_id: str
    retention: str
    expires_at: str

def make_missing_expiry_error(mid="msg-123", retention="durable_until_handled"):
    try:
        LegacyReceipt.model_validate({"message_id": mid, "retention": retention})
    except ValidationError as exc:
        return exc

class FailingClient:
    def __init__(self, exc):
        self._exc = exc
    def message_send(self, recipient, question, key):
        raise self._exc

class AcceptingClient:
    def __init__(self, **fields):
        self._receipt = SimpleNamespace(**fields)
    def message_send(self, recipient, question, key):
        return self._receipt

# 1. Legacy 11.26.1..11.26.3 missing-expiry durable error is classified for same-key recovery.
for legacy in ("11.26.1", "11.26.2", "11.26.3"):
    out = mod.send_durable_message(
        FailingClient(make_missing_expiry_error()), legacy, "r", "q", "k"
    )
    assert out == {"id": "msg-123", "outcome": "missing expiry rejected"}, out

# 2. Newer SDKs (11.26.4, 12.0.0-beta.5) must NOT excuse a durable-receipt ValidationError.
for newer in ("11.26.4", "11.26.8", "12.0.0-beta.5"):
    try:
        mod.send_durable_message(
            FailingClient(make_missing_expiry_error()), newer, "r", "q", "k"
        )
    except ValidationError:
        pass
    else:
        raise AssertionError(f"newer SDK {newer} unexpectedly excused ValidationError")

# 3. Legacy SDK with a non-durable or invalid-id ValidationError must still fail.
for bad_exc in (
    make_missing_expiry_error(retention="timed"),
    make_missing_expiry_error(mid=""),
):
    try:
        mod.send_durable_message(FailingClient(bad_exc), "11.26.1", "r", "q", "k")
    except AssertionError:
        pass
    else:
        raise AssertionError("invalid legacy ValidationError payload should have failed")

# 4. Newer SDK accepting a durable receipt succeeds with expected fields.
accepted = mod.send_durable_message(
    AcceptingClient(
        message_id="msg-456",
        retention="durable_until_handled",
        expires_at=None,
        idempotent_replay=False,
    ),
    "12.0.0-beta.5",
    "r",
    "q",
    "k",
)
assert accepted == {"id": "msg-456", "outcome": "accepted"}, accepted
print("OK")
`;
  const run = spawnSync(
    "python3",
    [
      "-c",
      `import importlib.util, pathlib, sys
p = pathlib.Path(${JSON.stringify(testdataDir)}) / "explorer-live-sdk.py"
spec = importlib.util.spec_from_file_location("explorer_live_sdk", p)
mod = importlib.util.module_from_spec(spec)
sys.modules["explorer_live_sdk"] = mod
spec.loader.exec_module(mod)
` + py,
    ],
    { encoding: "utf8" },
  );
  assert.equal(run.status, 0, run.stderr || run.stdout);
  assert.equal(run.stdout.trim(), "OK");
});

test("v12/07 local Secrets continuity check enforces separate backup and zero plaintext leakage", () => {
  const ref = "sage://secrets/0123456789abcdef0123456789abcdef";
  const secretValue = "synthetic-test-secret-never-logged";
  const ok = assertLocalSecretsContinuity({
    reference: ref,
    committedContent: `Service credential stored at ${ref}`,
    secretsStoreBackedUp: true,
    resolvedMatchesExpected: true,
    diagnosticText: `verified ${ref} after v12 restore`,
    forbiddenPlaintext: secretValue,
  });
  assert.deepEqual(ok, { reference: ref, verified: true });

  // Omitting separate sage-secrets backup must fail closed.
  assert.throws(
    () =>
      assertLocalSecretsContinuity({
        reference: ref,
        committedContent: `Service credential stored at ${ref}`,
        secretsStoreBackedUp: false,
        resolvedMatchesExpected: false,
        forbiddenPlaintext: secretValue,
      }),
    /Separate sage-secrets backup/,
  );

  // Leaking plaintext secret into committed memory or diagnostics must fail.
  assert.throws(
    () =>
      assertLocalSecretsContinuity({
        reference: ref,
        committedContent: `Leaked ${secretValue} at ${ref}`,
        secretsStoreBackedUp: true,
        resolvedMatchesExpected: true,
        forbiddenPlaintext: secretValue,
      }),
    /plaintext secret/,
  );
  assert.throws(
    () =>
      assertLocalSecretsContinuity({
        reference: ref,
        committedContent: `Stored at ${ref}`,
        secretsStoreBackedUp: true,
        resolvedMatchesExpected: true,
        diagnosticText: `debug: ${secretValue}`,
        forbiddenPlaintext: secretValue,
      }),
    /never echo plaintext/,
  );
});
