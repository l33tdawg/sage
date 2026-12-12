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
function selectPolicy(data, id) {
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
    home: home || "None recorded",
  };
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
                html`<dl>
                    <dt>Role</dt>
                    <dd>${policy.role}</dd>
                    <dt>Profile</dt>
                    <dd>${policy.profile}</dd>
                    <dt>Clearance</dt>
                    <dd>Level ${policy.clearance}</dd>
                    <dt>Home domain</dt>
                    <dd>${policy.home}</dd>
                  </dl>
                  <p>
                    Access to a specific memory also depends on its
                    classification, ownership and grants.
                  </p>`
              }
              <a
                href=${policy.pending ? "#/network" : "#" + accessControlHash({ item: id })}
                >${policy.pending ? "Review pending agents" : "Open Access Controls"}</a
              >`
    }
  </div>`;
}

export function AgentAccess({ id, sse }) {
  const [open, setOpen] = useState(false);
  useLayoutEffect(() => {
    const off = ["agent", "connection"].map((type) =>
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
