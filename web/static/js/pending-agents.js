import { fetchAppV23Access } from "./api.js";

const { useLayoutEffect, useState } = preactHooks;
const html = window.html;

export const reviewLink = (id) => "#/network?review=" + encodeURIComponent(id);

// Read the same queue at both ends of the link. Never infer pending status
// from an absent enrollment flag or treat a suspended Admin as a new agent.
export function pendingAgents(data) {
  if (
    data?.ok !== true ||
    data.active !== true ||
    data.error ||
    !Array.isArray(data.agents)
  )
    throw Error("Registration review unavailable.");
  const ids = new Set();
  return data.agents.filter((agent) => {
    const id = agent?.agent_id;
    if (
      typeof id !== "string" ||
      !id ||
      id.trim() !== id ||
      ids.has(id) ||
      typeof agent.needs_approval !== "boolean" ||
      typeof agent.enrollment_active !== "boolean" ||
      typeof agent.needs_reauthorization !== "boolean" ||
      agent.needs_approval === agent.enrollment_active ||
      (agent.needs_reauthorization && agent.enrollment_active)
    )
      throw Error("Could not verify the registration list.");
    ids.add(id);
    if (agent.status === "removed" && agent.needs_approval)
      throw Error("Registration list changed.");
    return agent.needs_approval && !agent.needs_reauthorization;
  });
}

export function PendingAgents({ sse }) {
  const [rows, show] = useState(null);
  const [version, retry] = useState(0);
  useLayoutEffect(() => {
    let live = true;
    const invalidate = () => {
      live = false;
      show(false);
    };
    const off = ["agent", "connection"].map((type) =>
      sse?.on(type, invalidate),
    );
    fetchAppV23Access()
      .then(pendingAgents)
      .then((agents) => {
        if (live)
          show(
            agents.map((a) => ({
              id: a.agent_id,
              name: a.name || a.registered_name || "Unnamed agent",
            })),
          );
      })
      .catch(() => {
        if (live) show(false);
      });
    return () => {
      live = false;
      off.forEach((stop) => stop?.());
    };
  }, [version, sse]);
  return html`<section class="mx-pending" aria-label="Pending registrations">
    <h3>Pending registrations</h3>
    <p role="status">
      ${rows === null ? "Checking registrations…" : rows === false ? "Couldn’t verify the current queue. Check dashboard access and refresh." : !rows.length ? "No registrations are waiting for approval." : "Match the full ID with your tool before opening a review in Agents. Opening a review grants no access."}
    </p>
    ${
      rows &&
      html`<ul>
        ${rows.map(
          ({ id, name }) =>
            html`<li key=${id}>
              <a href=${reviewLink(id)}
                ><strong>${name}</strong><code>${id}</code
                ><span>Review →</span></a
              >
            </li>`,
        )}
      </ul>`
    }
    <button
      class="btn"
      aria-disabled=${rows === null}
      onClick=${() => {
        if (rows !== null) {
          show(null);
          retry((n) => n + 1);
        }
      }}
    >
      Refresh registrations
    </button>
  </section>`;
}
