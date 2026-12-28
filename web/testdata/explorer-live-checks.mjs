import assert from "node:assert/strict";

export const EXPECTED_APP_VERSION = 30;

export function checkWarmAppVersion(
  nodeName,
  rawVersion,
  expectedVersion = EXPECTED_APP_VERSION,
) {
  const version = Number(rawVersion || 0);
  if (version > expectedVersion)
    throw Error(`${nodeName} unexpectedly advanced to app-v${version}`);
  return Number.isSafeInteger(version) && version === expectedVersion;
}

export function assertBackupManifest(
  manifest,
  {
    home,
    expectedVersion = EXPECTED_APP_VERSION,
    preBackupHeight,
    requireVersion = true,
  },
) {
  assert.equal(manifest?.kind, "sage-complete-stopped-node-backup-v1");
  assert.equal(manifest.sage_home, home);
  assert.equal(manifest.data_dir_nested, true);
  // A clean macOS shutdown must report the fresh genesis version even when
  // this node has never applied a single upgrade. v11.26.1 omits the version
  // for a fresh genesis without upgrade votes; check live versions on both
  // sides of the restore in either case.
  if (requireVersion || manifest.app_version !== undefined)
    assert.equal(manifest.app_version, expectedVersion);
  const persistedHeight = manifest.persisted_height;
  assert.ok(
    Number.isSafeInteger(persistedHeight) &&
      persistedHeight >= Number(preBackupHeight),
    "Backup manifest persisted_height must be at least the pre-backup height",
  );
  return persistedHeight;
}

export function assertRestoredApplication(
  info,
  { expectedVersion = EXPECTED_APP_VERSION, persistedHeight },
) {
  const response = info?.result?.response;
  const appVersion = Number(response?.app_version);
  assert.ok(
    Number.isSafeInteger(appVersion) && appVersion === expectedVersion,
    `Restored application reported app-v${response?.app_version}; expected app-v${expectedVersion}`,
  );
  const replayedHeight = Number(response?.last_block_height);
  assert.ok(
    Number.isSafeInteger(replayedHeight) && replayedHeight >= persistedHeight,
    "Restored application must replay through the stopped backup height",
  );
}

// A failed pickup alone can't distinguish a read-only member from a lost
// identity or inactive group authority. Verify the active group flag, the
// reviewer's active enrollment, and the exact persisted policy together.
export function assertReviewerGroupPolicy(
  accessPayload,
  { reviewer, assignee },
) {
  assert.equal(
    accessPayload?.group_authority_active,
    true,
    "App-v26 group authority must remain active",
  );
  const agents = Array.isArray(accessPayload?.agents)
    ? accessPayload.agents
    : [];
  const groups = Array.isArray(accessPayload?.groups)
    ? accessPayload.groups
    : [];
  const member = agents.find((a) => a.agent_id === reviewer);
  const group = groups.find((g) => g.group_id === "stock-review");
  assert.equal(member?.role, "member");
  assert.equal(member.home_domain, "review-home");
  assert.equal(member.needs_approval, false);
  assert.equal(member.enrollment_active, true);
  assert.equal(member.needs_reauthorization, false);
  assert.notEqual(member.status, "removed");
  assert.equal(group?.member_authority, "read");
  assert.deepEqual(group.members, [assignee, reviewer].sort());
  return {
    clearance: member.clearance,
    capabilities: member.capabilities,
    profile: member.profile,
    enrollment: member.enrollment_revision,
    role: member.role_revision,
    group: group.revision,
  };
}

const SECRET_REF_RE = /^sage:\/\/secrets\/[0-9a-f]{32}$/;

// v12/07: Verify local Secrets reference continuity across v11.26.1 -> v12
// stopped-node backup/restore without ever echoing or logging plaintext secret
// material. Both the committed memory's sage://secrets/<id> reference AND the
// separate OS-account sage-secrets store must survive together; omitting the
// separate sage-secrets backup must fail closed cleanly.
export function assertLocalSecretsContinuity({
  reference,
  committedContent,
  secretsStoreBackedUp,
  resolvedMatchesExpected,
  diagnosticText = "",
  forbiddenPlaintext = "",
}) {
  assert.match(
    String(reference || ""),
    SECRET_REF_RE,
    "Local secret reference must match canonical sage://secrets/<32-hex> format",
  );
  assert.ok(
    String(committedContent || "").includes(reference),
    "Restored committed memory must retain the exact sage://secrets reference",
  );
  if (forbiddenPlaintext) {
    assert.ok(
      !String(committedContent || "").includes(forbiddenPlaintext),
      "Committed memory must never store the plaintext secret value",
    );
    assert.ok(
      !String(diagnosticText || "").includes(forbiddenPlaintext),
      "Upgrade diagnostics must never echo plaintext secret values",
    );
  }
  assert.equal(
    secretsStoreBackedUp,
    true,
    "Separate sage-secrets backup is required alongside stopped-node backup",
  );
  assert.equal(
    resolvedMatchesExpected,
    true,
    "Local secrets show must resolve the restored reference after v12 upgrade",
  );
  return { reference, verified: true };
}
