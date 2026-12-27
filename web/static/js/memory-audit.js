import { fetchLineage, fetchTaskOwnership } from "./api.js?v=1";
import { ExplorerLock, TrailMessages, watchEvidence } from "./memory-evidence.js?v=1";
import { checkTrail, readSource } from "./memory-lineage.js?v=3";

const { useLayoutEffect, useMemo, useRef, useState } = preactHooks;
const html = window.html;

const taskStates = new Map([
  ["planned", "Planned"],
  ["in_progress", "In progress"],
  ["done", "Done"],
  ["dropped", "Dropped"],
]);
const timeMs = value => {
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : null;
};
const validTime = value => timeMs(value) != null;
const when = value => {
  const parsed = timeMs(value);
  return parsed == null ? "Time not recorded" : new Date(parsed).toLocaleString();
};
const stateName = value => taskStates.get(value) || "Unclassified";
const validSequence = value => typeof value === "string" && /^[1-9]\d{0,18}$/.test(value);
const validStatus = value => typeof value === "string" && (value === "" || taskStates.has(value));

function validTaskChange(change, index, all) {
  if (
    !change ||
    !validSequence(change.sequence) ||
    (index && BigInt(change.sequence) >= BigInt(all[index - 1].sequence)) ||
    !validTime(change.recorded_at) ||
    !Number.isSafeInteger(change.version) ||
    change.version < 0 ||
    !validStatus(change.prior_status) ||
    !validStatus(change.next_status) ||
    ![change.prior_assignee, change.next_assignee, change.prior_pickup, change.next_pickup].every(
      value => typeof value === "string",
    )
  )
    return false;
  switch (change.operation) {
    case "assignment":
    case "board_status":
    case "set_assignee":
      return !change.actor;
    case "pickup":
      return (
        !!change.actor &&
        change.actor === change.next_assignee &&
        change.actor === change.next_pickup &&
        change.next_status === "in_progress"
      );
    case "agent_status":
      return (
        !!change.actor &&
        change.actor === change.prior_assignee &&
        change.actor === change.next_assignee &&
        ["done", "dropped"].includes(change.next_status)
      );
    default:
      return false;
  }
}

// The ownership endpoint rechecks task access independently. The audit view
// only renders a task history tied to this exact committed record.
function checkedTask(source, task) {
  if (
    !task ||
    task.memory_id !== source.id ||
    task.domain_tag !== source.domain ||
    task.content !== source.content ||
    (source.author === "CEREBRUM Root"
      ? task.agent_is_root !== true
      : task.submitting_agent !== source.author) ||
    typeof task.assignee !== "string" ||
    !validStatus(task.task_status) ||
    (task.task_picked_up_by !== undefined && typeof task.task_picked_up_by !== "string") ||
    (task.changes !== undefined &&
      (!Array.isArray(task.changes) ||
        task.changes.length > 100 ||
        !task.changes.every(validTaskChange))) ||
    !Array.isArray(task.notices) ||
    task.notices.length > 100 ||
    task.notices.some(
      (notice, index) =>
        !notice ||
        !Number.isSafeInteger(notice.version) ||
        notice.version < 1 ||
        (index && notice.version >= task.notices[index - 1].version) ||
        typeof notice.agent !== "string" ||
        !notice.agent.trim() ||
        (notice.created_at != null && typeof notice.created_at !== "string") ||
        (notice.acknowledged_at != null && typeof notice.acknowledged_at !== "string"),
    ) ||
    (task.changes_truncated !== undefined && typeof task.changes_truncated !== "boolean") ||
    (task.truncated !== undefined && typeof task.truncated !== "boolean") ||
    (task.replacements !== undefined &&
      (!Array.isArray(task.replacements) ||
        task.replacements.length > 100 ||
        !task.replacements.every(
          link =>
            link &&
            typeof link.original_id === "string" &&
            !!link.original_id &&
            typeof link.replacement_id === "string" &&
            !!link.replacement_id &&
            link.original_id !== link.replacement_id &&
            [link.original_id, link.replacement_id].includes(source.id) &&
            validSequence(link.sequence) &&
            validTime(link.recorded_at),
        ))) ||
    (task.participant_names !== undefined &&
      (!task.participant_names ||
        typeof task.participant_names !== "object" ||
        Array.isArray(task.participant_names) ||
        Object.entries(task.participant_names).some(
          ([id, name]) => !id || typeof name !== "string",
        )))
  )
    throw Error("Task history unavailable");
  return {
    memory_id: task.memory_id,
    domain_tag: task.domain_tag,
    submitting_agent: task.submitting_agent || "",
    agent_is_root: task.agent_is_root === true,
    content: task.content,
    task_status: task.task_status,
    assignee: task.assignee,
    task_picked_up_by: task.task_picked_up_by || "",
    changes: (task.changes || []).map(change => ({
      sequence: change.sequence,
      recorded_at: change.recorded_at,
      operation: change.operation,
      version: change.version,
      actor: change.actor || "",
      prior_status: change.prior_status,
      next_status: change.next_status,
      prior_assignee: change.prior_assignee,
      next_assignee: change.next_assignee,
      prior_pickup: change.prior_pickup,
      next_pickup: change.next_pickup,
    })),
    changes_truncated: task.changes_truncated === true,
    notices: task.notices.map(notice => ({
      version: notice.version,
      agent: notice.agent,
      created_at: notice.created_at || null,
      acknowledged_at: notice.acknowledged_at || null,
    })),
    truncated: task.truncated === true,
    replacements: (task.replacements || []).map(link => ({
      original_id: link.original_id,
      replacement_id: link.replacement_id,
      sequence: link.sequence,
      recorded_at: link.recorded_at,
    })),
    participant_names: Object.fromEntries(
      Object.entries(task.participant_names || {})
        .filter(([id, name]) => id && typeof name === "string" && name.trim())
        .sort(([a], [b]) => a.localeCompare(b)),
    ),
  };
}

async function readAudit(record, signal) {
  const lineage = checkTrail(await fetchLineage(record.id, signal), { id: record.id });
  let task = null;
  if (
    lineage.local_task === true &&
    !lineage.copy_origin &&
    lineage.record.status === "committed"
  ) {
    task = checkedTask(
      lineage.record,
      await fetchTaskOwnership(record.id, true, signal),
    );
  }
  return { lineage, task };
}

function changeTitle(change, label) {
  switch (change.operation) {
    case "pickup":
      return `Picked up by ${label(change.actor)}`;
    case "agent_status":
      return `${change.next_status === "done" ? "Completed" : "Dropped"} by ${label(change.actor)}`;
    case "board_status":
      if (
        change.next_status === "planned" &&
        ["done", "dropped"].includes(change.prior_status)
      )
        return "Reopened on the board";
      return "Status changed on the board";
    case "assignment":
      if (!change.next_assignee) return "Assignment cleared";
      return change.prior_assignee
        ? "Reassigned on the board"
        : "Assigned on the board";
    default:
      return "Assignee updated";
  }
}

function changeDetail(change, label) {
  const detail = [];
  if (change.prior_status !== change.next_status)
    detail.push(`${stateName(change.prior_status)} → ${stateName(change.next_status)}`);
  if (change.prior_assignee !== change.next_assignee) {
    if (
      change.operation === "board_status" &&
      ["done", "dropped"].includes(change.next_status)
    )
      detail.push(
        "Attributed to " +
          (label(change.next_assignee) || "nobody"),
      );
    else
      detail.push(
        `${label(change.prior_assignee) || "Unassigned"} → ${label(change.next_assignee) || "Unassigned"}`,
      );
  }
  if (change.prior_pickup && change.prior_pickup !== change.next_pickup)
    detail.push(`Previous pickup: ${label(change.prior_pickup)}`);
  return detail.join(" · ");
}

function buildEvents({ lineage, task }) {
  const events = [];
  const record = lineage.record;
  events.push({
    key: `record:${record.id}`,
    type: "record",
    category: "Consensus record",
    title: record.content || "Only the content hash is recorded.",
    detail: `${record.status === "challenged" ? "Challenged" : "Committed"} · ${record.domain} · Filed by ${record.author} · ${record.id}`,
    id: record.id,
    at: timeMs(record.created_at),
    atText: record.created_at,
    actors: record.author ? [record.author] : [],
    offchain: false,
  });
  for (const [kind, items] of [
    ["source", lineage.sources],
    ["derived", lineage.derivatives],
  ]) {
    for (const item of items) {
      events.push({
        key: `${kind}:${item.id}`,
        type: kind,
        category: kind === "source" ? "Declared source" : "Derived record",
        title: item.content || "Hash-only record",
        detail: `${item.status === "challenged" ? "Challenged" : "Committed"} · ${item.domain} · Filed by ${item.author} · ${item.id}`,
        id: item.id,
        at: timeMs(item.created_at),
        atText: item.created_at,
        actors: item.author ? [item.author] : [],
        offchain: false,
      });
    }
  }
  if (lineage.message_citation) {
    const c = lineage.message_citation;
    events.push({
      key: `citation:${c.message_id}:${c.part}`,
      type: "citation",
      category: "Filing citation",
      title: c.part === "reply" ? "Cited reply" : "Cited request",
      detail: `From ${c.from} to ${c.to} · Message ID ${c.message_id} · Recorded message time; message text is checked separately.`,
      at: timeMs(c.sent_at),
      atText: c.sent_at,
      actors: [c.from, c.to].filter(Boolean),
      offchain: false,
    });
  }
  if (!task) return events;

  const names = task.participant_names;
  const label = id => {
    if (!id) return "";
    const name = names[id];
    return name && name !== id ? `${name} · ${id}` : id;
  };
  for (const change of task.changes) {
    const actors = [
      change.actor,
      change.prior_assignee,
      change.next_assignee,
      change.prior_pickup,
      change.next_pickup,
    ].filter(Boolean);
    events.push({
      key: `task-change:${change.sequence}`,
      type: "task-change",
      category: "Local task change",
      title: changeTitle(change, label),
      detail: [
        changeDetail(change, label),
        `Local event ${change.sequence}${change.version ? ` · Version ${change.version}` : ""}`,
      ]
        .filter(Boolean)
        .join(" · "),
      at: timeMs(change.recorded_at),
      atText: change.recorded_at,
      actors: [...new Set(actors)],
      offchain: true,
    });
  }
  for (const notice of task.notices) {
    events.push({
      key: `notice:${notice.version}`,
      type: "notice",
      category: "Assignment notice",
      title: `Assignment notice · version ${notice.version}`,
      detail: label(notice.agent),
      at: timeMs(notice.created_at),
      atText: notice.created_at,
      actors: [notice.agent],
      offchain: true,
    });
    // An acknowledgment can arrive much later and is not a pickup. Keep it
    // out of the notice text so a cutoff also excludes it from search.
    if (notice.acknowledged_at) {
      events.push({
        key: `acknowledgment:${notice.version}`,
        type: "acknowledgment",
        category: "Notice acknowledgment",
        title: `Acknowledged assignment notice · version ${notice.version}`,
        detail: label(notice.agent),
        at: timeMs(notice.acknowledged_at),
        atText: notice.acknowledged_at,
        actors: [notice.agent],
        offchain: true,
      });
    }
  }
  for (const link of task.replacements) {
    events.push({
      key: `replacement:${link.sequence}`,
      type: "replacement",
      category: "Task edit link",
      title:
        link.original_id === record.id
          ? "Replaced by another task"
          : "Replaces an earlier task",
      detail: `${link.original_id} → ${link.replacement_id} · Local event ${link.sequence}`,
      at: timeMs(link.recorded_at),
      atText: link.recorded_at,
      actors: [],
      offchain: true,
    });
  }
  return events;
}

function AuditTimeline({ data, cutoff, changeCut, actor, changeActor, query, changeQuery, reverse, changeReverse, onMessages }) {
  const { task } = data;
  const all = useMemo(() => buildEvents(data), [data]);
  const dates = useMemo(() => {
    const times = new Set(all.map(event => event.at).filter(value => value != null));
    // Refresh can add or remove earlier rows. Keep the user's time as a
    // slider stop even if the corresponding event is no longer available.
    if (cutoff != null) times.add(cutoff);
    return [...times].sort((a, b) => a - b);
  }, [all, cutoff]);
  const index = cutoff == null ? dates.length - 1 : dates.indexOf(cutoff);
  const names = task?.participant_names || {};
  const actorLabel = id => {
    const name = names[id];
    return name && name !== id ? `${name} · ${id}` : id;
  };
  const inPeriod = all.filter(event => cutoff == null || event.at == null || event.at <= cutoff);
  const contributors = [
    ...new Set(inPeriod.flatMap(event => event.actors).filter(Boolean)),
  ].sort((a, b) => actorLabel(a).localeCompare(actorLabel(b)));
  const outsidePeriod = actor !== "" && !contributors.includes(actor);
  const terms = query.trim().toLowerCase().split(/\s+/).filter(Boolean);
  const visible = inPeriod.filter(event => {
    if (actor && !event.actors.includes(actor)) return false;
    const text = [event.category, event.title, event.detail, ...event.actors]
      .join(" ")
      .toLowerCase();
    return terms.every(term => text.includes(term));
  });
  const dated = visible.filter(event => event.at != null);
  const undated = visible.filter(event => event.at == null);
  dated.sort((a, b) =>
    reverse ? b.at - a.at || a.key.localeCompare(b.key) : a.at - b.at || a.key.localeCompare(b.key),
  );
  const ordered = [...dated, ...undated];
  const step = delta => {
    const next = index + delta;
    if (next < 0 || next >= dates.length) return;
    changeCut(next === dates.length - 1 ? null : dates[next]);
  };
  const truncation = [
    task?.changes_truncated ? "older local task changes" : "",
    task?.truncated ? "older assignment notices" : "",
  ].filter(Boolean);
  const limitNotes = [
    cutoff != null ? "Later recorded events are hidden by the cutoff." : "",
    undated.length > 0
      ? `${undated.length} undated ${undated.length === 1 ? "event is" : "events are"} shown after the timeline without inferring a time.`
      : "",
  ].filter(Boolean);

  return html`<div class="mx-audit-body">
    <section class="mx-audit-summary" aria-label="Audit scope">
      <p>
        <strong>Read-only audit trail</strong> · Each timeline event comes from
        the verified ledger record or the local task history for that exact ID.
        Local task changes and notices are outside consensus. A record or
        citation does not prove the claim is true.
      </p>
      <small>
        Current access is rechecked; a changed record, task or connection
        closes this evidence. The cutoff filters recorded times only and never
        replays historical permissions.
      </small>
    </section>
    <div class="mx-audit-controls">
      <div class="mx-row mx-audit-time">
        <b>${cutoff == null ? "All recorded times" : `Through ${when(dates[index])}`}</b>
        <small>${dates.length > 1 ? `Step ${index + 1} of ${dates.length}` : "Recorded times"}</small>
      </div>
      <div class="mx-row mx-audit-seek">
        <button
          aria-label="Previous audit time"
          disabled=${index <= 0}
          onClick=${() => step(-1)}
        >‹</button>
        <input
          aria-label="Audit trail cutoff"
          type="range"
          min="0"
          max=${Math.max(0, dates.length - 1)}
          disabled=${dates.length < 2}
          value=${Math.max(0, index)}
          aria-valuetext=${dates.length ? when(dates[index]) : "No dated events"}
          onInput=${event => {
            const next = Number(event.currentTarget.value);
            changeCut(next === dates.length - 1 ? null : dates[next]);
          }}
        />
        <button
          aria-label="Next audit time"
          disabled=${index >= dates.length - 1}
          onClick=${() => step(1)}
        >›</button>
        <button disabled=${cutoff === null} onClick=${() => changeCut(null)}>Latest</button>
      </div>
      <input
        type="search"
        class="mx-audit-search"
        aria-label="Search this audit trail"
        placeholder="Search recorded events, IDs or contributors"
        value=${query}
        onInput=${event => changeQuery(event.currentTarget.value)}
      />
      <div class="mx-row mx-audit-filters">
        <label>
          Contributor
          <select aria-label="Filter audit trail by contributor" value=${outsidePeriod ? " " : actor} onChange=${event => changeActor(event.currentTarget.value)}>
            <option value="">All contributors</option>
            ${outsidePeriod && html`<option value=" " disabled>No events for this contributor</option>`}
            ${contributors.map(id => html`<option value=${id}>${actorLabel(id)}</option>`)}
          </select>
        </label>
        <button onClick=${() => changeReverse(!reverse)}>
          ${reverse ? "Newest first" : "Oldest first"}
        </button>
      </div>
      <div class="mx-row mx-audit-actions">
        <button data-tour="audit-messages" onClick=${onMessages}>
          Search messages for this record
        </button>
        <small role="status">${ordered.length} visible ${ordered.length === 1 ? "event" : "events"}</small>
      </div>
    </div>
    ${truncation.length > 0 && html`<p class="mx-audit-limit" role="status">
      Only the newest page is shown here; ${truncation.join(" and ")} may exist.
      Open Task ownership to page through the full local history.
    </p>`}
    ${limitNotes.length > 0 && html`<p class="mx-audit-limit">${limitNotes.join(" ")}</p>`}
    ${ordered.length
      ? html`<ol class="mx-audit-list">
          ${ordered.map(
            event => html`<li class="mx-audit-event" data-kind=${event.type}>
              <div class="mx-row">
                <span class=${`mx-audit-category ${event.offchain ? "offchain" : ""}`}>${event.category}</span>
                <time datetime=${event.atText || ""}>${event.at == null ? "Time not recorded" : when(event.atText)}</time>
              </div>
              <p class="mx-audit-event-title">${event.title}</p>
              <small>${event.detail}</small>
              ${event.actors.length > 0 && html`<small class="mx-audit-actors">Contributors: ${event.actors.map(actorLabel).join(" · ")}</small>`}
            </li>`,
          )}
        </ol>`
      : html`<p role="status">No authorized events match this filter and cutoff.</p>`}
  </div>`;
}

export function AuditTrail({ record, close, sse }) {
  const dialog = useRef();
  const title = useRef();
  const [mode, setMode] = useState("timeline");
  const [state, setState] = useState({ loading: true });
  const [cutoff, setCutoff] = useState(null);
  const [actor, setActor] = useState("");
  const [query, setQuery] = useState("");
  const [reverse, setReverse] = useState(false);

  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    return () => el.close();
  }, []);
  useLayoutEffect(() => {
    title.current?.focus();
  }, [mode]);
  useLayoutEffect(() => {
    if (state.error) return;
    return watchEvidence(
      sse,
      signal => readAudit(record, signal),
      data => setState({ data }),
      () => {
        setState({ error: true });
        requestAnimationFrame(() => title.current?.focus());
      },
      state.data,
    );
  }, [record, sse, state]);

  function cancel(event) {
    event.preventDefault();
    close();
  }
  function closed(event) {
    if (event.currentTarget.isConnected) close();
  }
  function refresh() {
    setState({ loading: true });
  }
  function openMessages() {
    setMode("messages");
  }
  function backToTimeline() {
    setMode("timeline");
  }
  const target = state.data
    ? {
        id: state.data.lineage.record.id,
        chain: state.data.lineage.chain_id,
        hash: state.data.lineage.record.content_hash,
        kind: "messages",
      }
    : null;

  return html`<dialog
    class="mx-evidence mx-audit"
    aria-labelledby="mx-audit-title"
    ref=${dialog}
    onCancel=${cancel}
    onClose=${closed}
  >
    <div class="mx-row mx-audit-header">
      <h2 tabindex="-1" id="mx-audit-title" ref=${title}>Audit trail</h2>
      <div class="mx-actions">
        ${mode === "messages" && html`<button onClick=${backToTimeline}>Back to audit trail</button>`}
        ${mode === "timeline" && html`<button onClick=${refresh} disabled=${state.loading}>Refresh</button>`}
        <${ExplorerLock} />
        <button onClick=${close}>Close</button>
      </div>
    </div>
    ${state.loading
      ? html`<p role="status">Checking the record, its recorded links and local task history…</p>`
      : state.error
        ? html`<div>
            <p role="alert">
              Couldn’t verify the record, its task history or the current
              access. Evidence is hidden until you check again.
            </p>
            <button onClick=${refresh}>Try again</button>
          </div>`
        : mode === "messages"
          ? html`<div class="mx-audit-messages">
              <h3>Messages tied to this record</h3>
              <p>
                Messages are checked separately against this record and your
                current message access. A citation or ID mention is a lead, not
                proof that the message supports the conclusion.
              </p>
              <${TrailMessages}
                sse=${sse}
                target=${target}
                read=${readSource}
                focus=${() => title.current?.focus()}
              />
            </div>`
          : html`<${AuditTimeline}
              data=${state.data}
              cutoff=${cutoff}
              changeCut=${setCutoff}
              actor=${actor}
              changeActor=${setActor}
              query=${query}
              changeQuery=${setQuery}
              reverse=${reverse}
              changeReverse=${setReverse}
              onMessages=${openMessages}
            />`}
  </dialog>`;
}
