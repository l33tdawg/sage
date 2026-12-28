import { AccessGuide, classifications } from "./access-guide.js";
import { APPV26_GROUP_AUTHORITY_OPTIONS } from "./group-authority.js";
import { reviewLink } from "./pending-agents.js";
import { fetchAppV23Access } from "./api.js";
import { accessControlHash } from "./access-controls-ui.js";

const { useLayoutEffect, useState } = preactHooks;
const html = window.html;

const roles = new Map([
  ["member", "Member"],
  ["manager", "Manager"],
  ["admin", "Admin"],
]);
const profiles = new Map([
  ["standard", "Standard"],
  ["read_only", "Read-only"],
  ["companion", "Companion"],
  ["legacy_restricted", "Legacy restrictions"],
]);

// Keep only the selected policy. An enrollment is not a per-record access check.
export function selectPolicy(data, id) {
  if (
    data?.ok !== true ||
    data.active !== true ||
    data.error ||
    !Array.isArray(data.agents)
  )
    return null;
  const matches = data.agents.filter((a) => a?.agent_id === id);
  if (matches.length !== 1) return null;
  const a = matches[0];
  if (a.status === "removed") return null;
  if (a.needs_approval === true && a.enrollment_active === false) {
    if (a.needs_reauthorization === true)
      return { state: "Suspended · Root must reauthorize this admin" };
    if (a.needs_reauthorization === false)
      return { state: "Awaiting approval", pending: true };
  }
  const role = roles.get(a.role),
    profile = profiles.get(a.profile);
  const home = a.home_domain;
  if (
    a.enrollment_active !== true ||
    a.needs_approval !== false ||
    a.needs_reauthorization !== false ||
    !role ||
    !profile ||
    !Number.isInteger(a.clearance) ||
    a.clearance < 0 ||
    a.clearance > 4 ||
    (home !== undefined && typeof home !== "string")
  )
    return null;
  return {
    state: "Active enrollment",
    role,
    profile,
    clearance: a.clearance,
    groups: memberships(data, id),
    profileKey: a.profile,
    home: home || "None recorded",
  };
}

// Limits and canonical ordering follow internal/store/appv23_local_rbac.go.
// Match only local membership. Federated readers are separate, even if an
// identifier happens to match. Do not infer a missing tier from the role.
function memberships(data, id) {
  if (data.group_authority_active === false)
    return { message: "Explicit group rules aren’t active on this node." };
  const unknown = {
    message: "Couldn’t verify local groups. Reopen this review to check again.",
  };
  if (
    data.group_authority_active !== true ||
    !Array.isArray(data.groups) ||
    data.groups.length > 256
  )
    return unknown;
  const active = new Map();
  for (const a of data.agents) {
    if (!a?.agent_id || active.has(a.agent_id)) return unknown;
    active.set(
      a.agent_id,
      a.enrollment_active === true &&
        a.needs_approval === false &&
        a.needs_reauthorization === false &&
        a.status !== "removed",
    );
  }
  const seen = new Set(),
    rows = [];
  for (const g of data.groups) {
    if (
      typeof g?.group_id !== "string" ||
      !/^[a-z0-9_.-]{1,64}$/.test(g.group_id) ||
      seen.has(g.group_id) ||
      !Array.isArray(g.members) ||
      g.members.length > 64 ||
      g.members.some(
        (m, i) =>
          typeof m !== "string" || !m || (i > 0 && m <= g.members[i - 1]),
      )
    )
      return unknown;
    seen.add(g.group_id);
    if (!g.members.includes(id)) continue;
    const tier = APPV26_GROUP_AUTHORITY_OPTIONS.find(
      (t) => t.key === g.member_authority,
    );
    if (
      !tier ||
      typeof g.name !== "string" ||
      !Number.isSafeInteger(g.revision) ||
      g.revision < 1 ||
      rows.length >= 16
    )
      return unknown;
    rows.push({
      id: g.group_id,
      name: g.name.trim(),
      revision: g.revision,
      rule: g.members.every((m) => active.get(m)) ? tier.name : null,
      solo: g.members.length === 1,
    });
  }
  return rows.length ? { rows } : { message: "No local group memberships." };
}

function LocalGroups({ groups, profile, reviewOnly }) {
  return html`<section class="mx-local-groups" aria-label="Local access groups">
    <h4>Local access groups</h4>
    ${
      groups.message
        ? html`<p>${groups.message}</p>`
        : html` <p>
              Group rules apply to other members’ own domains, not shared
              domains. If two agents share several groups, the strongest rule
              applies.
            </p>
            ${profile === "read_only" ? html`<p>Read-only blocks changes even when a group allows them.</p>` : profile === "companion" ? html`<p>Companion limits writes to this agent’s home domain.</p>` : null}
            <ul>
              ${groups.rows.map(
                (g) =>
                  html`<li key=${g.id}>
                    <${reviewOnly ? "span" : "a"}
                      href=${reviewOnly ? undefined : "#" + accessControlHash({ tab: "groups", item: g.id })}
                      ><strong>${g.name || g.id}</strong>
                      <small
                        >${(g.name ? g.id + " · " : "") + "Revision " + g.revision}</small
                      ></>
                    <span
                      ><span>${g.rule || "Membership needs review"}</span
                      >${g.solo && html`<small>No other local members</small>`}</span
                    >
                  </li>`,
              )}
            </ul>`
    }
  </section>`;
}

export function PolicyFacts({ policy, reviewOnly = false }) {
  return html`<dl>
      <dt>Role</dt>
      <dd>${policy.role}</dd>
      <dt>Profile</dt>
      <dd>${policy.profile}</dd>
      ${!reviewOnly && html`<dt>Clearance</dt>
        <dd>Level ${policy.clearance} · ${classifications[policy.clearance]}</dd>`}
      <dt>Home domain</dt>
      <dd>${policy.home}</dd>
    </dl>
    <p>
      ${reviewOnly
        ? "These are the agent’s local settings. A group rule alone doesn’t tell you what the agent can do with this memory."
        : "Access to a specific memory also depends on its classification, ownership, grants and profile restrictions."}
    </p>
    <${LocalGroups}
      groups=${policy.groups}
      profile=${policy.profileKey}
      reviewOnly=${reviewOnly}
    />`;
}

function Policy({ id }) {
  const [policy, set] = useState(undefined);
  useLayoutEffect(() => {
    let current = true;
    fetchAppV23Access()
      .then((data) => selectPolicy(data, id))
      .catch(() => null)
      .then((result) => {
        if (current) set(result);
      });
    return () => {
      current = false;
    };
  }, [id]);
  return html`<div role="status">
    ${
      policy === undefined
        ? "Reading current policy…"
        : !policy
          ? "Couldn’t verify this agent’s policy. Close and reopen to try again."
          : html` <strong>${policy.state}</strong>
              <div class="mx-access-id">Agent ID · <code>${id}</code></div>
              ${
                policy.role &&
                html`<${PolicyFacts} policy=${policy} />
                  <${AccessGuide} />`
              }
              <a
                href=${policy.pending ? reviewLink(id) : "#" + accessControlHash({ item: id })}
                >${policy.pending ? "Review pending agents" : "Open Access Controls"}</a
              >`
    }
  </div>`;
}

export function AgentAccess({ id, sse }) {
  const [open, setOpen] = useState(false);
  useLayoutEffect(() => {
    const off = ["agent", "connection", "access"].map((type) =>
      sse?.on(type, () => setOpen(false)),
    );
    return () => off.forEach((fn) => fn?.());
  }, [sse]);
  return html`<section class="mx-access" aria-label="Current agent access">
    <button aria-expanded=${open} onClick=${() => setOpen(!open)}>
      ${open ? "Hide current access" : "Review current access"}
    </button>
    ${open && html`<${Policy} id=${id} />`}
  </section>`;
}
