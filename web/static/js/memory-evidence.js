import { fetchTaskOwnership, fetchPipeline } from "./api.js?v=1";

const { useEffect, useLayoutEffect, useMemo, useRef, useState } = preactHooks;
const html = window.html;
const labels = new Map([
  ["planned", "Planned"],
  ["in_progress", "In progress"],
  ["done", "Done"],
  ["dropped", "Dropped"],
]);
const time = (value) =>
  Number.isFinite(Date.parse(value))
    ? new Date(value).toLocaleString()
    : "Time not recorded";

// Never merge a response with a different graph record. An assignment, an
// acknowledgment and a pickup are distinct; none identifies the closer.
async function taskSnapshot(record) {
  const t = await fetchTaskOwnership(record.id);
  if (
    t.memory_id !== record.id ||
    t.domain_tag !== record.domain ||
    t.submitting_agent !== record.agent ||
    typeof t.assignee !== "string" ||
    !Array.isArray(t.notices) ||
    t.notices.some(
      (n, i) =>
        !Number.isSafeInteger(n.version) ||
        n.version < 1 ||
        !n.agent ||
        typeof n.agent !== "string" ||
        (i > 0 && n.version >= t.notices[i - 1].version),
    )
  )
    throw Error("Inconsistent ownership record");
  return t;
}
function TaskDetails({ task: t }) {
  const terminal = ["done", "dropped"].includes(t.task_status);
  return html`<dl>
      <dt>Status</dt>
      <dd>${labels.get(t.task_status) || "Unclassified"}</dd>
      <dt>${terminal ? "Attributed to" : "Assigned to"}</dt>
      <dd>
        ${terminal ? t.assignee || t.task_picked_up_by || "Not recorded" : t.assignee || "Unassigned"}
      </dd>
      <dt>Picked up by</dt>
      <dd>
        ${t.task_picked_up_by || "Not recorded"}${t.task_picked_up_at && html`<small>${time(t.task_picked_up_at)}</small>`}
      </dd>
      <dt>Status updated</dt>
      <dd>${time(t.task_status_updated_at)}</dd>
    </dl>
    ${terminal && html`<small>The record doesn’t identify who closed the task.</small>`}
    <h3>Assignment notices</h3>
    <small
      >Newest version first. Notices can be added later, so their dates may
      differ from assignment dates. Acknowledgment doesn’t prove pickup.</small
    >
    ${
      t.notices.length
        ? html`<ol class="mx-notices">
            ${t.notices.map(
              (n, i) =>
                html`<li key=${n.version}>
                  <small
                    >${"Version " + n.version + " · Notice created " + time(n.created_at)}</small
                  >
                  <strong>${n.agent}</strong>
                  <small
                    >${n.acknowledged_at ? "Acknowledged " + time(n.acknowledged_at) : "No acknowledgment recorded"}</small
                  >
                  ${t.notices[i + 1]?.version < n.version - 1 && html`<div class="mx-gap">Gap in the retained notices</div>`}
                </li>`,
            )}
          </ol>`
        : html`<p>No assignment notices retained for this task.</p>`
    }
    ${t.truncated && html`<small>Only the 100 most recent notices are shown.</small>`}`;
}
// Match complete local identifiers only. Free text is a lead, never a
// governed relationship. Do not add any of these to the graph.
function ids(text) {
  return new Set(text.match(/[a-zA-Z0-9_-]+/g)?.filter((s) => s.length >= 16));
}
function mentions(records, messages) {
  const sources = records.map((n) => ({
    record: n,
    tokens: ids([n.content, ...(n.tags || [])].join(" ")),
  }));
  return messages.map((m) => {
    const tokens = ids([m.payload, m.result].join(" "));
    const references = [];
    for (const source of sources) {
      // Only resolve a stored local journal ID to a visible committed journal.
      if (
        m.journal_id === source.record.id &&
        m.status === "completed" &&
        !m.source_chain_id &&
        source.record.agent === "sage-system" &&
        source.record.domain === "agent-pipeline" &&
        source.record.memory_type === "observation"
      ) {
        references.push({
          record: source.record,
          label: "Recorded completion journal",
        });
        continue;
      }
      const fromMessage = tokens.has(source.record.id),
        fromRecord = source.tokens.has(m.pipe_id);
      if (fromMessage || fromRecord)
        references.push({
          record: source.record,
          label:
            fromMessage && fromRecord
              ? "IDs mentioned both ways"
              : fromMessage
                ? "Message or reply mentions memory ID"
                : "Memory excerpt or tag mentions message ID",
        });
    }
    return { message: m, references };
  });
}
function MessageSearch({ items, records, record, go }) {
  const [query, setQuery] = useState(""),
    [only, setOnly] = useState(!!record);
  const index = useMemo(() => mentions(records, items), [records, items]);
  const terms = query.toLowerCase().trim().split(/\s+/);
  const results = index.filter(({ message: m, references }) => {
    if (only && !references.some((r) => r.record.id === record.id))
      return false;
    const content = [
      ...references.map((r) => r.record.id),
      m.pipe_id,
      m.from_name,
      m.from_agent,
      m.to_name,
      m.to_agent,
      m.to_provider,
      m.intent,
      m.payload,
      m.result,
    ]
      .join(" ")
      .toLowerCase();
    return terms.every((t) => content.includes(t));
  });
  return html`
    <input
      type="search"
      placeholder="Search agents, text, replies or IDs"
      aria-label="Search loaded messages"
      value=${query}
      onInput=${(e) => setQuery(e.target.value)}
    />
    ${record && html`<label><input type="checkbox" checked=${only} onChange=${(e) => setOnly(e.target.checked)} /> Only references to this memory</label>`}
    <small role="status"
      >${results.length} of ${items.length} loaded messages · Up to 100 recent
      messages</small
    >
    <p>
      A journal records completion. ID mentions in text or tags are leads, not
      verified citations.
    </p>
    ${!results.length && html`<p>No matching messages in this view.</p>`}
    ${results.map(
      ({ message: m, references }) =>
        html`<details key=${m.pipe_id}>
          <summary>
            ${m.from_name || m.from_agent || "Unknown sender"} →
            ${m.to_name || m.to_agent || m.to_provider || "Unknown recipient"}
            <small>${m.intent} · ${time(m.created_at)} · ${m.status}</small>
          </summary>
          <small>Message ID · ${m.pipe_id}</small>
          <small
            >From · ${m.from_agent || "Unknown"}<br />To ·
            ${m.to_agent || m.to_provider || "Unknown"}</small
          >
          <p>${m.payload}</p>
          ${
            m.result &&
            html`<b>Result</b>
              <p>${m.result}</p>`
          }
          ${references.map(({ record: n, label }) => html`<button class="mx-item" onClick=${() => go(n.id)}><b>${label} →</b><span>${n.content}</span><small>${n.id}</small></button>`)}
        </details>`,
    )}
  `;
}

function Evidence({ request, records, close, select }) {
  const dialog = useRef();
  const [state, setState] = useState({ loading: true });
  const [attempt, retry] = useState(0);
  const { kind, record } = request;
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    return () => el.close();
  }, []);
  useEffect(() => {
    let live = true;
    const pending =
      kind === "task"
        ? taskSnapshot(record)
        : fetchPipeline({ limit: 100 }).then(({ items }) => {
            if (
              !Array.isArray(items) ||
              items.some((m) => !m || typeof m.pipe_id !== "string")
            )
              throw Error();
            return items;
          });
    pending
      .then((data) => {
        if (live) setState({ data });
      })
      .catch(() => {
        if (live) setState({ failed: true });
      });
    return () => {
      live = false;
    };
  }, [attempt, kind, record]);
  function go(id) {
    dialog.current.close();
    select(id);
  }
  return html`<dialog
    class="mx-evidence"
    ref=${dialog}
    aria-labelledby="mx-evidence-title"
    onClose=${close}
  >
    <div class="mx-row">
      <h2 id="mx-evidence-title">
        ${kind === "task" ? "Task ownership" : "Agent messages"}
      </h2>
      <button onClick=${() => dialog.current.close()}>Close</button>
    </div>
    ${
      record &&
      !state.failed &&
      html`<p>${record.content}</p>
        <small
          >${"Filed by " + (record.agent_label || record.agent || "Unknown")}${record.agent_label && record.agent ? " (" + record.agent + ")" : ""}<br />
          Memory ID: ${record.id}</small
        >`
    }
    ${
      state.loading
        ? html`<p role="status">Loading…</p>`
        : html` ${state.failed ? html`<p role="alert">Couldn’t load records. Check dashboard access and try again.</p>` : kind === "task" ? html`<${TaskDetails} task=${state.data} />` : html`<${MessageSearch} items=${state.data} record=${record} records=${records} go=${go} />`}
            <button
              onClick=${() => {
                setState({ loading: true });
                retry(attempt + 1);
              }}
            >
              ${state.failed ? "Try again" : "Refresh records"}
            </button>`
    }
  </dialog>`;
}

export { Evidence };
