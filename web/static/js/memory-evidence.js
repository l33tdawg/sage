import { OperatorNote, recipients } from "./operator-note.js?v=1";
import {
  fetchTaskOwnership,
  fetchPipeline,
  fetchPipelineStats,
  fetchCompletion,
  fetchLineage,
  fetchCitingMemories,
} from "./api.js?v=1";

const { useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;
// A modal makes the toolbar inert. Keep the same lock action within reach.
export const ExplorerLockContext = preact.createContext(null);
export function ExplorerLock({ className = "" }) {
  const lock = preactHooks.useContext(ExplorerLockContext);
  return lock && html`<button class=${className} type="button" onClick=${lock}>Lock CEREBRUM</button>`;
}

export const TaskCardContext = preact.createContext(null);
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

// Only the trail can supply a redacted author instead of a literal agent ID.
const trailRoot = Symbol("trailRoot");
const editLink = Symbol("editLink");
const maxEditSteps = 8;

function confirmsEdit(card, link) {
  return Array.isArray(card.replacements) && card.replacements.some(edge =>
    edge && sameFields(edge, link, ["original_id", "replacement_id", "sequence", "recorded_at"]));
}

// Never merge a response with a different graph record. An assignment, an
// acknowledgment and a pickup are distinct; only an agent status event
// can identify an agent who closed the work.
export async function taskSnapshot(record, card = false, signal, page = {}) {
  const t = await fetchTaskOwnership(record.id, card, signal, page);
  return checkedTask(record, t, card, page);
}

// Task submission can arrive before the committed card is readable. A 404
// also covers hidden records, so never infer approval or even existence.
async function firstActivityCard(id, signal, waiting) {
  const delays = [1000, 2000, 4000];
  for (let attempt = 0; ; attempt++) {
    try {
      return await fetchTaskOwnership(id, true, signal);
    } catch (err) {
      if (signal.aborted || err.status !== 404 || attempt >= delays.length) throw err;
      if (!attempt) waiting();
      await new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          signal.removeEventListener("abort", stop);
          resolve();
        }, delays[attempt]);
        function stop() {
          clearTimeout(timer);
          reject(signal.reason);
        }
        signal.addEventListener("abort", stop, { once: true });
      });
    }
  }
}

function checkedTask(record, t, card, page) {
  if (
    t.memory_id !== record.id ||
    t.domain_tag !== record.domain ||
    (record[editLink] && !confirmsEdit(t, record[editLink])) ||
    (record[trailRoot]
      ? !card || t.agent_is_root !== true
      : t.submitting_agent !== record.agent) ||
    (card &&
      record.expectedContent !== undefined &&
      t.content !== record.expectedContent) ||
    (card &&
      (typeof t.content !== "string" ||
        (t.task_status !== "" && !labels.has(t.task_status)))) ||
    typeof t.assignee !== "string" ||
    (t.replacements !== undefined &&
      (!Array.isArray(t.replacements) ||
        t.replacements.length > 100 ||
        !t.replacements.every(
          (link) =>
            link &&
            typeof link.original_id === "string" &&
            !!link.original_id &&
            typeof link.replacement_id === "string" &&
            !!link.replacement_id &&
            link.original_id !== link.replacement_id &&
            [link.original_id, link.replacement_id].includes(record.id) &&
            typeof link.sequence === "string" &&
            /^[1-9]\d{0,18}$/.test(link.sequence) &&
            Number.isFinite(Date.parse(link.recorded_at)),
        ))) ||
    (t.changes !== undefined &&
      (!Array.isArray(t.changes) ||
        t.changes.length > 100 ||
        !t.changes.every(validChange))) ||
    (page.change &&
      (!t.changes?.length ||
        BigInt(t.changes[0].sequence) >= BigInt(page.change))) ||
    !Array.isArray(t.notices) ||
    t.notices.length > 100 ||
    (page.notice &&
      (!t.notices.length || t.notices[0].version >= page.notice)) ||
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

function validChange(c, i, all) {
  if (
    !c ||
    typeof c.sequence !== "string" ||
    !/^[1-9]\d{0,18}$/.test(c.sequence) ||
    (i && BigInt(c.sequence) >= BigInt(all[i - 1].sequence)) ||
    !Number.isFinite(Date.parse(c.recorded_at)) ||
    !Number.isSafeInteger(c.version) ||
    c.version < 0 ||
    ![
      c.prior_status,
      c.next_status,
      c.prior_pickup,
      c.next_pickup,
      c.prior_assignee,
      c.next_assignee,
    ].every((v) => typeof v === "string")
  )
    return false;
  switch (c.operation) {
    case "assignment":
    case "board_status":
    case "set_assignee":
      return !c.actor;
    case "pickup":
      return (
        !!c.actor &&
        c.actor === c.next_assignee &&
        c.actor === c.next_pickup &&
        c.next_status === "in_progress"
      );
    case "agent_status":
      return (
        !!c.actor &&
        c.actor === c.prior_assignee &&
        c.actor === c.next_assignee &&
        ["done", "dropped"].includes(c.next_status)
      );
    default:
      return false;
  }
}
function changeTitle(c, label = (id) => id) {
  switch (c.operation) {
    case "pickup":
      return `Picked up by ${label(c.actor)}`;
    case "agent_status":
      return `${c.next_status === "done" ? "Completed" : "Dropped"} by ${label(c.actor)}`;
    case "board_status":
      if (
        c.next_status === "planned" &&
        ["done", "dropped"].includes(c.prior_status)
      )
        return "Reopened on the board";
      return "Status changed on the board";
    case "assignment":
      if (!c.next_assignee) return "Assignment cleared";
      return c.prior_assignee
        ? "Reassigned on the board"
        : "Assigned on the board";
    default:
      return "Assignment updated";
  }
}
const stateName = (s) => labels.get(s) || "Unclassified";
function participants(c) {
  if (c.actor) return [c.actor];
  return [...new Set([c.prior_assignee, c.next_assignee].filter(Boolean))];
}
function HistoryPager({ kind, history, more, boundary, move }) {
  const path = history[kind];
  if (!more && !path.length) return null;
  const noun = kind === "change" ? "changes" : "notices";
  return html`<div class="mx-history-pager">
    <small>${"Page " + (path.length + 1) + " · Up to 100 " + noun}</small>
    ${path.length > 0 && html`<button onClick=${() => move(kind, path.slice(0, -1))}>${"Newer " + noun}</button>`}
    ${more && boundary && html`<button onClick=${() => move(kind, [...path, boundary])}>${"Older " + noun}</button>`}
    ${path.length > 1 && html`<button onClick=${() => move(kind, [])}>${"Latest " + noun}</button>`}
  </div>`;
}
function ChangeHistory({
  changes = [],
  truncated,
  search,
  label,
  history,
  move,
}) {
  return html`<h3 tabindex="-1" data-event="change">Task history</h3>
    <${HistoryPager}
      kind="change"
      history=${history}
      move=${move}
      more=${truncated}
      boundary=${changes.at(-1)?.sequence}
    />
    ${
      !changes.length
        ? html`<p>
            No local changes recorded. The current assignee and notices can’t
            establish who closed earlier work.
          </p>`
        : html`
            <small
              >Newest first · Recorded on this node, outside consensus. Earlier
              activity may be missing.</small
            >
            <ol class="mx-notices mx-changes">
              ${changes.map(
                (c) =>
                  html`<li key=${c.sequence}>
                    <strong>${changeTitle(c, label)}</strong>
                    ${c.prior_status !== c.next_status && html`<div>${stateName(c.prior_status)} → ${stateName(c.next_status)}</div>`}
                    ${c.prior_assignee !== c.next_assignee && html`<div>${c.operation === "board_status" && ["done", "dropped"].includes(c.next_status) ? "Attributed to " + label(c.next_assignee) : (label(c.prior_assignee) || "Unassigned") + " → " + (label(c.next_assignee) || "Unassigned")}</div>`}
                    ${c.prior_pickup && c.prior_pickup !== c.next_pickup && html`<div>Previous pickup: ${label(c.prior_pickup)}</div>`}
                    <small
                      ><time datetime=${c.recorded_at} title=${c.recorded_at}
                        >${time(c.recorded_at)}</time
                      >
                      ${" · Local event " + c.sequence}${c.operation === "assignment" && c.version ? ` · Version ${c.version}` : ""}</small
                    >
                    ${participants(c).length > 0 && html`<button data-event=${c.sequence} onClick=${() => search(c)}>${participants(c).length === 2 ? "Search handoff messages" : "Search agent messages"}</button>`}
                  </li>`,
              )}
            </ol>
          `
    } `;
}
export function taskParticipants(t, exact = false) {
  const names = new Map(
    Object.entries(t.participant_names || {}).filter(
      ([id, name]) => id && typeof name === "string" && name.trim(),
    ),
  );
  const prefixes = new Map();
  for (const id of names.keys()) {
    const prefix = id.slice(0, 10);
    prefixes.set(prefix, (prefixes.get(prefix) || 0) + 1);
  }
  const label = (id) => {
    if (!names.has(id)) return id;
    const prefix = id.slice(0, 10);
    return (
      names.get(id) +
      " · " +
      (!exact && id.length > 16 && prefixes.get(prefix) === 1
        ? prefix + "…"
        : id)
    );
  };

  return { label, names };
}

export function TaskConflict({ before, live, refresh, assignment = false }) {
  // A server conflict can arrive before the task event, or concern the
  // recipient alone. Never describe an unchanged snapshot as a newer card.
  const field = assignment ? "assignment_review" : "status_review";
  const updated = live[field] !== before[field];
  useLayoutEffect(() => {
    if (!updated) refresh();
  }, []);
  const previous = taskParticipants(before, true).label;
  const current = taskParticipants(live, true).label;
  const status = (t) => labels.get(t.task_status) || "Needs status";
  const owner = (t, label) =>
    closedTask(t)
      ? "Attributed to " +
        (label(t.assignee || t.task_picked_up_by) || "nobody")
      : t.assignee
        ? "Assigned to " + label(t.assignee)
        : "Unassigned";
  const differences = [
    before.task_status !== live.task_status && [
      "Status",
      status(before),
      status(live),
    ],
    (before.assignee !== live.assignee ||
      closedTask(before) !== closedTask(live)) && [
      "Responsibility",
      owner(before, previous),
      owner(live, current),
    ],
    before.task_picked_up_by !== live.task_picked_up_by && [
      "Last pickup",
      previous(before.task_picked_up_by) || "None recorded",
      current(live.task_picked_up_by) || "None recorded",
    ],
  ].filter(Boolean);
  return html`<p role="alert">
      ${assignment ? "The task, recipient or access changed." : "Task changed."}
      Your change was not saved.
    </p>
    <div aria-live="polite">
      ${
        updated &&
        differences.length > 0 &&
        html`<section aria-label="What changed" class="mx-note-body">
          ${differences.map(([title, from, to]) => html`<div key=${title}><strong>${title}</strong><br />Before: ${from}<br />Now: ${to}</div>`)}
          ${closedTask(live) && html`<small>Attribution alone doesn’t identify who closed the task.</small>`}
        </section>`
      }
      <p>Return to the card and review it before making another change.</p>
    </div>`;
}
function closedTask(t) {
  return ["done", "dropped"].includes(t.task_status);
}

// An edit creates another task. Never infer an edit from similar wording,
// an assignee or the board order. Both current cards must attest the same link.
async function readEdit(task, link, signal) {
  const ids = [link.original_id, link.replacement_id];
  return Promise.all(ids.map(async id => {
    const card = await fetchTaskOwnership(id, true, signal);
    if (card.memory_id !== id || card.domain_tag !== task.domain_tag ||
        typeof card.content !== "string" || !card.content.trim() ||
        typeof card.submitting_agent !== "string" || !card.submitting_agent ||
        typeof card.assignee !== "string" ||
        (card.task_status !== "" && !labels.has(card.task_status)) ||
        !confirmsEdit(card, link) ||
        (id === task.memory_id && !sameFields(card, task,
          ["submitting_agent", "task_status", "assignee", "task_picked_up_by", "task_status_updated_at"])))
      throw Error("Task edit changed");
    const { label } = taskParticipants(card, true);
    const closed = closedTask(card);
    return {
      id, agent: card.submitting_agent, root: !!card.agent_is_root, text: card.content.replace(/^\[TASK\] /, ""),
      author: card.agent_is_root ? "CEREBRUM Root" : label(card.submitting_agent),
      status: stateName(card.task_status),
      responsibility: closed
        ? "Attributed to " + (label(card.assignee || card.task_picked_up_by) || "Not recorded")
        : card.assignee ? "Assigned to " + label(card.assignee) : "Unassigned",
    };
  }));
}

function EditComparison({ task, link, sse, navigation }) {
  const [cards, show] = useState(null);
  useLayoutEffect(() => watchEvidence(sse, signal => readEdit(task, link, signal),
    show, () => show(false)), [task, link, sse]);
  if (cards === false) return html`<p role="alert">SAGE couldn’t verify both tasks and their edit history. Refresh records to check again.</p>`;
  if (!cards) return html`<p role="status">Checking both tasks…</p>`;
  return html`<section class="mx-edit-comparison" aria-label="Task comparison">
    <small role="status">Both tasks verified. Status and assignment are current, not a snapshot at the time of the edit.</small>
    ${cards.map((card, i) => html`<div key=${card.id}>
      <strong>${i ? "Replacement" : "Original"}${card.id === task.memory_id ? " · Viewing" : ""}</strong>
      <p>${card.text}</p>
      <small>Filed by ${card.author}</small>
      <small>${card.status} · ${card.responsibility}</small>
      <small>Task ID · ${card.id}</small>
      ${card.id !== task.memory_id && (navigation.visited.has(card.id)
        ? html`<small>Already in this review. Use Back to previous task.</small>`
        : navigation.full
          ? html`<small>Review up to eight edits at once. Start a new review from this task to continue.</small>`
          : html`<button onClick=${() => navigation.follow(task, link, card)}>
              ${i ? "Inspect replacement ownership" : "Inspect original ownership"}
            </button>`)}
    </div>`)}
    <small>The edit links the two tasks. It doesn’t transfer ownership or prove who completed the work.</small>
  </section>`;
}

function TaskEdits({ task, sse, navigation }) {
  const [selected, choose] = useState(null);
  return html`<h3>Local task edits</h3>
    ${task.replacements.map(link => {
      const next = link.original_id === task.memory_id;
      const open = link === selected;
      return html`<div key=${link.sequence}>
        <p>${next ? "Replaced by " + link.replacement_id : "Replaces " + link.original_id}
          <small>${time(link.recorded_at) + " · Local event " + link.sequence}</small></p>
        <button data-event=${"edit-" + link.sequence} aria-expanded=${open} onClick=${() => choose(open ? null : link)}>
          ${open ? "Hide comparison" : next ? "Compare with replacement" : "Compare with original"}
        </button>
        ${open && html`<${EditComparison} navigation=${navigation} task=${task} link=${link} sse=${sse} />`}
      </div>`;
    })}`;
}

function TaskDetails({ task: t, search, history, move, sse, navigation }) {
  const { label, names } = taskParticipants(t);
  const terminal = closedTask(t);
  return html`<dl>
      <dt>Current status</dt>
      <dd>${labels.get(t.task_status) || "Unclassified"}</dd>
      <dt>${terminal ? "Attributed to" : "Assigned to"}</dt>
      <dd>
        ${terminal ? label(t.assignee || t.task_picked_up_by) || "Not recorded" : label(t.assignee) || "Unassigned"}
      </dd>
      <dt>
        ${!terminal && !t.assignee && t.task_picked_up_by ? "Previous pickup" : "Picked up by"}
      </dt>
      <dd>
        ${label(t.task_picked_up_by) || "Not recorded"}${t.task_picked_up_at && html`<small>${time(t.task_picked_up_at)}</small>`}
      </dd>
      <dt>Status updated</dt>
      <dd>${time(t.task_status_updated_at)}</dd>
    </dl>
    ${terminal && html`<small>Attribution alone doesn’t identify who closed the task.</small>`}
    ${t.replacements?.length > 0 && html`<${TaskEdits} navigation=${navigation} task=${t} sse=${sse} />`}
    ${
      names.size > 0 &&
      html`<details class="mx-task-identities">
        <summary>Current agent names and full IDs</summary>
        <small
          >Names can change. The history below uses current names alongside the
          recorded IDs.</small
        >
        ${[...names].map(([id, name]) => html`<p key=${id}><b>${name}</b><br /><code>${id}</code></p>`)}
      </details>`
    }
    <button data-event="task" onClick=${() => search()}>
      Search task references
    </button>
    <${ChangeHistory}
      label=${label}
      changes=${t.changes}
      truncated=${t.changes_truncated}
      history=${history}
      move=${move}
      search=${search}
    />
    <h3 tabindex="-1" data-event="notice">Assignment notices</h3>
    <${HistoryPager}
      kind="notice"
      history=${history}
      move=${move}
      more=${t.truncated}
      boundary=${t.notices.at(-1)?.version}
    />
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
                  <strong>${label(n.agent)}</strong>
                  <small
                    >${n.acknowledged_at ? "Acknowledged " + time(n.acknowledged_at) : "No acknowledgment recorded"}</small
                  >
                  ${t.notices[i + 1]?.version < n.version - 1 && html`<div class="mx-gap">Gap in the retained notices</div>`}
                </li>`,
            )}
          </ol>`
        : html`<p>No assignment notices retained for this task.</p>`
    } `;
}
// Match complete local identifiers only. Free text is a lead, never a
// governed relationship. Do not add any of these to the graph.
function ids(text) {
  return new Set(text.match(/[a-zA-Z0-9_-]+/g)?.filter((s) => s.length >= 16));
}
// Date loses fractional seconds beyond milliseconds. Keep the original
// fraction so adjacent periods never share a message at the boundary.
function instant(value, days = 0) {
  const fraction = /T\d\d:\d\d:\d\d(?:\.(\d{1,9}))?(?:Z|[+-]\d\d:\d\d)$/.exec(
    value,
  );
  const ms = Date.parse(value);
  if (!fraction || !Number.isFinite(ms)) throw Error("Missing sent time");
  return (
    new Date(ms + days * 86400000).toISOString().slice(0, 19) +
    "." +
    (fraction[1] || "").padEnd(9, "0") +
    "Z"
  );
}

function eventWindow(scope) {
  if (!scope.period) return;
  const at = scope.event.recorded_at;
  const start = scope.period === "before" ? -1 : 0;
  return { sent_from: instant(at, start), sent_before: instant(at, start + 1) };
}

function matchesParticipant(m, participant) {
  if (participant.sent_from) {
    const sent = instant(m.created_at);
    if (sent < participant.sent_from || sent >= participant.sent_before)
      return false;
  }
  const { agent_id, direction, peer_id, remote_chain_id } = participant;
  if (direction === "network") {
    if (!remote_chain_id || !peer_id) return false;
    if (participant.activity_id) {
      const outbound = participant.activity_flow === "outbound";
      const reply = participant.activity_kind === "result";
      if (!!m.destination_chain_id !== (outbound !== reply)) return false;
      if (!outbound && (participant.activity_id !== (reply ? "reply:" : "") + m.pipe_id ||
          (reply && m.status !== "completed"))) return false;
    }
    return (
      (!m.source_chain_id && !m.source_pipe_id && m.destination_chain_id === remote_chain_id &&
        m.from_agent === agent_id && m.to_agent === peer_id) ||
      (!m.destination_chain_id && m.source_chain_id === remote_chain_id &&
        m.to_agent === agent_id && m.from_agent === peer_id)
    );
  }
  if (direction === "local" || direction === "conversation") {
    if (m.source_chain_id || m.source_pipe_id || m.destination_chain_id)
      return false;
    if (direction === "local")
      return m.from_agent === agent_id || m.to_agent === agent_id;
    return (
      (m.from_agent === agent_id && m.to_agent === peer_id) ||
      (m.from_agent === peer_id && m.to_agent === agent_id)
    );
  }
  if (m.source_pipe_id && !m.source_chain_id) return false;
  return direction === "sent"
    ? !m.source_chain_id && m.from_agent === agent_id
    : direction === "received" &&
        !m.destination_chain_id &&
        m.to_agent === agent_id;
}
// A retained exchange outlives the directory entry. Use only the recorded
// endpoints and network; the history read rechecks the local roster.
function networkHistoryLink(m, sse) {
  const incoming = m.source_chain_id;
  const network = incoming || m.destination_chain_id;
  if (![network, m.from_agent, m.to_agent].every(id => typeof id === "string" && id.trim()))
    return null;
  const agentID = incoming ? m.to_agent : m.from_agent;
  const remote = { peer_id: incoming ? m.from_agent : m.to_agent, remote_chain_id: network };
  if (!matchesParticipant(m, { ...remote, direction: "network", agent_id: agentID }))
    return null;
  return html`<${LocalAgentMessages} agentID=${agentID} sse=${sse}
    remote=${remote} label="View network conversation" />`;
}

function messageRoute(m) {
  if (m.source_chain_id) return "Received from chain " + m.source_chain_id;
  if (m.destination_chain_id) return "Sent to chain " + m.destination_chain_id;
  if (m.source_pipe_id) return "Origin unavailable";
  return m.from_agent === "operator" && m.from_provider === "operator"
    ? "Local operator note"
    : "Local message";
}
function localCompletion(m) {
  return (
    m.status === "completed" &&
    !m.source_chain_id &&
    !m.source_pipe_id &&
    !m.destination_chain_id
  );
}
function mentions(records, messages) {
  const sources = records.map((n) => ({
    record: n,
    tokens: n.sourceTokens || ids([n.content, ...(n.tags || [])].join(" ")),
    tagTokens: n.sourceTokens && ids((n.tags || []).join(" ")),
  }));
  return messages.map((m) => {
    const tokens = ids([m.payload, m.result].join(" "));
    const references = [];
    for (const source of sources) {
      // Only resolve a stored local journal ID to a visible committed journal.
      if (
        m.journal_id === source.record.id &&
        localCompletion(m) &&
        m.completion_kind !== "closed_without_reply" &&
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
      const citation = source.record.sourceTokens && source.record.citation;
      const cited = citation && citation.message_id === m.pipe_id;
      const tagged = source.tagTokens?.has(m.pipe_id);
      if (
        source.record.sourceTokens &&
        (fromMessage || fromRecord || cited || tagged)
      ) {
        const reasons = [];
        if (cited) reasons.push("Filer cited this " + citation.part);
        if (fromRecord) reasons.push("Record mentions message ID");
        if (tagged) reasons.push("Tag mentions message ID");
        if (fromMessage && !source.record.fullSource)
          reasons.push("Message or reply mentions memory ID");
        else if (ids(m.payload || "").has(source.record.id))
          reasons.push("Request mentions memory ID");
        if (
          source.record.fullSource &&
          ids(m.result || "").has(source.record.id)
        )
          reasons.push("Reply mentions memory ID");
        references.push({ record: source.record, label: reasons.join(" · ") });
      } else if (fromMessage || fromRecord)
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
const activityWindows = new Map([[300, "5 minutes"], [60, "1 minute"], [10, "10 seconds"]]);

function notificationOffset(message, nearby) {
  const stamp = nearby.completion ? message.completed_at : message.created_at;
  return typeof stamp === "string" ? Date.parse(stamp) - nearby.at : NaN;
}

function timingLabel(message, nearby) {
  const offset = notificationOffset(message, nearby);
  const action = nearby.completion ? "Completed" : "Sent";
  if (!offset) return action + " at notification time";
  const seconds = Math.floor(Math.abs(offset) / 1000);
  const elapsed = seconds ? seconds + (seconds === 1 ? " second" : " seconds") : "less than 1 second";
  return action + " " + elapsed + (offset < 0 ? " before" : " after") + " notification";
}

function matching(index, record, query, only, status, nearby) {
  const terms = query.toLowerCase().trim().split(/\s+/);
  return index.filter(({ message: m, references }) => {
    if (status && m.status !== status) return false;
    if (nearby) {
      const offset = notificationOffset(m, nearby);
      if (!Number.isFinite(offset) || Math.abs(offset) > (nearby.seconds ?? 300) * 1000) return false;
    }
    if (only && !references.some((r) => r.record.id === record.id))
      return false;
    const content = [
      ...references.map((r) => r.record.id),
      m.pipe_id,
      m.source_chain_id,
      m.destination_chain_id,
      m.source_pipe_id,
      !m.source_chain_id && !m.source_pipe_id ? m.from_name : "",
      m.from_agent,
      !m.destination_chain_id ? m.to_name : "",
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
}

// Hand back only the current page. Earlier pages are positions, not cached
// payloads. Search terms and memory IDs never have to travel with the cursor.
async function messagePage(
  records,
  record,
  attempt,
  signal,
  pair,
  participant,
) {
  const { path, query, only, scan } = attempt;
  const scope = pair
    ? {
        agent_id: pair[0],
        direction: pair.length === 1 ? "local" : "conversation",
        peer_id: pair[1],
        ...attempt.period,
      }
    : participant;
  let cursor = path.at(-1);
  const visited = new Set(path);
  let checked = 0;
  for (let pageNumber = 1; ; pageNumber++) {
    const limit = cursor ? 25 : 100;
    const {
      items,
      participant: returned,
      status: returnedStatus,
      next_cursor: next = "",
      has_more: more,
    } = await fetchPipeline({
      history: true,
      limit,
      cursor,
      signal,
      participant: scope,
      status: attempt.status,
    });
    if (
      !Array.isArray(items) ||
      items.length > limit ||
      new Set(items.map((m) => m?.pipe_id)).size !== items.length ||
      items.some((m) => !m || typeof m.pipe_id !== "string" || !m.pipe_id) ||
      (attempt.status &&
        (returnedStatus !== attempt.status ||
          typeof more !== "boolean" ||
          items.some((m) => m.status !== attempt.status))) ||
      (scope &&
        (returned?.agent_id !== scope.agent_id ||
          returned?.direction !== scope.direction ||
          returned?.peer_id !== scope.peer_id ||
          returned?.remote_chain_id !== scope.remote_chain_id ||
          returned?.activity_id !== scope.activity_id ||
          returned?.activity_flow !== scope.activity_flow ||
          returned?.activity_kind !== scope.activity_kind ||
          (scope.activity_id && (items.length > 1 || more || next)) ||
          returned?.sent_from !== scope.sent_from ||
          returned?.sent_before !== scope.sent_before ||
          typeof more !== "boolean" ||
          items.some((m) => !matchesParticipant(m, scope)))) ||
      typeof next !== "string" ||
      next.length > 1024 ||
      (next && visited.has(next)) ||
      (more !== undefined && more !== !!next) ||
      (next && !items.length)
    )
      throw Error("Invalid history page");
    checked += items.length;
    const index = mentions(records, items);
    if (
      !scan ||
      !next ||
      pageNumber === 4 ||
      matching(index, record, query, only, attempt.status, attempt.nearby).length
    ) {
      return {
        index,
        pair,
        participant,
        period: attempt.period,
        next,
        checked,
        path: [...path.slice(0, -1), cursor],
        legacy: more === undefined,
        focusFilter: attempt.focusFilter,
      };
    }
    visited.add(next);
    cursor = next;
  }
}

function sameFields(a, b, keys) {
  return keys.every((k) => (a[k] ?? "") === (b[k] ?? ""));
}

function checkCitingList(d, m) {
  if (
    !sameFields(d, m, [
      "pipe_id",
      "from_agent",
      "to_agent",
      "created_at",
      "completed_at",
      "status",
      "payload",
      "result",
    ]) ||
    typeof d.chain_id !== "string" ||
    !d.chain_id ||
    !Number.isInteger(d.window) ||
    d.window < 1 ||
    !Array.isArray(d.items) ||
    d.items.length > d.window
  )
    throw Error("Message changed");
  const seen = new Set();
  for (const { part, record: n } of d.items) {
    if (
      !["request", "reply"].includes(part) ||
      (part === "reply" &&
        (!m.result || !m.completed_at || m.status !== "completed")) ||
      !n ||
      !n.id ||
      typeof n.id !== "string" ||
      seen.has(n.id) ||
      ![m.from_agent, m.to_agent].includes(n.author) ||
      (part === "reply" && n.author !== m.from_agent) ||
      !["committed", "challenged"].includes(n.status) ||
      typeof n.content !== "string" ||
      !/^[0-9a-f]{64}$/.test(n.content_hash)
    )
      throw Error("Invalid citation");
    seen.add(n.id);
  }
  return d;
}

function sameCitation(a, b) {
  return sameFields(a || {}, b || {}, [
    "message_id",
    "part",
    "from",
    "to",
    "sent_at",
  ]);
}

function citationMatches(c, m) {
  const reply = c.part === "reply";
  return (
    !m.source_chain_id &&
    !m.source_pipe_id &&
    !m.destination_chain_id &&
    c.message_id === m.pipe_id &&
    c.from === (reply ? m.to_agent : m.from_agent) &&
    c.to === (reply ? m.from_agent : m.to_agent) &&
    !!c.text &&
    c.text === (reply ? m.result : m.payload) &&
    Number.isFinite(Date.parse(c.sent_at)) &&
    c.sent_at === (reply ? m.completed_at : m.created_at) &&
    (!reply ||
      (m.status === "completed" &&
        m.completion_kind !== "closed_without_reply"))
  );
}

async function inspectFiling(target, m, signal) {
  const { record: n, part, chain } = target;
  const d = await fetchLineage(n.id, signal, true);
  const c = d.message_citation;
  if (
    d.chain_id !== chain ||
    !d.record ||
    !sameFields(n, d.record, [
      "id",
      "content_hash",
      "status",
      "domain",
      "author",
      "created_at",
    ]) ||
    typeof d.record.content !== "string" ||
    !c ||
    c.part !== part ||
    !citationMatches(c, m)
  )
    throw Error("Filing changed");
  return d.record;
}

// A delivery deadline is not a retention deadline. Keep the same evidence
// on screen only while its read endpoint confirms it. Never change a filing
// under the reader or use stream payloads as proof of continued access.
export function watchEvidence(sse, read, show, unavailable, initial) {
  return readEvidence(sse, read, show, unavailable, { initial, repeat: true });
}

// Only current local names may change during inspection. Never apply this
// refresh policy to recorded evidence or to the IDs selected by the user.
export function watchContributorNames(sse, authors, show, clear) {
  async function read(signal) {
    const names = [];
    for (const agent of await recipients(signal)) {
      const id = agent.agent_id;
      const name = agent.name.trim();
      if (authors.has(id) && name && name !== id && name !== "CEREBRUM Root")
        names.push([id, name]);
    }
    return names;
  }
  return readEvidence(sse, read, show, clear, { repeat: "directory" });
}

function onEvidenceLoss(sse, invalidate, signal) {
  function visibility() {
    if (document.hidden) invalidate();
  }
  const off = sse
    ? [
        sse.on("connection", ({ connected }) => {
          if (!connected) invalidate();
        }),
        ...["access", "forget", "recovery"].map((name) =>
          sse.on(name, invalidate),
        ),
      ]
    : [];
  window.addEventListener("offline", invalidate, { signal });
  window.addEventListener("pagehide", invalidate, { signal });
  document.addEventListener("visibilitychange", visibility, { signal });
  signal.addEventListener("abort", () => off.forEach((cancel) => cancel()));
  visibility();
}

// A card can also open from task creation, outside the board. Retire the
// entire editor on interruption; retry mounts a fresh read, never a write.
export function TaskCardReview({ sse, children }) {
  const [lost, hide] = useState(false);
  const retry = useRef();
  useLayoutEffect(() => {
    if (lost) {
      retry.current.focus();
      return;
    }
    const c = new AbortController();
    onEvidenceLoss(sse, () => hide(true), c.signal);
    return () => c.abort();
  }, [lost, sse]);
  if (!lost) return children;
  return html`<p role="alert">
      This review was interrupted. Check the current task before repeating any change.
    </p>
    <button ref=${retry} onClick=${() => {
      retry.current.closest("dialog")?.querySelector("h2")?.focus();
      hide(false);
    }}>Check task again</button>`;
}

// Cover the initial request and every retry as well as displayed evidence.
// A late response from before a disconnect must never repopulate the dialog.
export function readEvidence(sse, read, show, unavailable, { initial, repeat } = {}) {
  const controller = new AbortController();
  const { signal } = controller;
  let timer,
    snapshot = JSON.stringify(initial);
  function invalidate() {
    if (signal.aborted) return;
    stop();
    unavailable();
  }
  function stop() {
    clearTimeout(timer);
    controller.abort();
  }
  async function check() {
    if (signal.aborted) return;
    timer = setTimeout(invalidate, 10000);
    try {
      const result = await read(signal);
      if (signal.aborted) return;
      if (!repeat) {
        stop();
        show(result);
        return;
      }
      const next = JSON.stringify(result);
      if (snapshot !== next) {
        if (snapshot !== undefined && repeat !== "directory") return invalidate();
        show(result);
      }
      snapshot = next;
      clearTimeout(timer);
      timer = setTimeout(check, 15000);
    } catch (err) {
      if (!signal.aborted) {
        stop();
        unavailable(snapshot === undefined ? err : undefined);
      }
    }
  }
  onEvidenceLoss(sse, invalidate, signal);
  if (signal.aborted) return stop;
  if (initial !== undefined) timer = setTimeout(check, 15000);
  else check();
  return stop;
}

function CitingMemories({ message: m, unavailable, sse }) {
  const trigger = useRef(),
    panel = useRef(),
    restore = useRef();
  const [target, setTarget] = useState(null),
    [data, setData] = useState(null);
  function move(next) {
    setData(null);
    setTarget(next);
  }
  useLayoutEffect(() => {
    if (!target) return;
    const parent = trigger.current.closest("details");
    const collapse = () => {
      if (!parent.open) move(null);
    };
    parent.addEventListener("toggle", collapse);
    panel.current.focus();
    const stop = watchEvidence(
      sse,
      (signal) =>
        target.record
          ? inspectFiling(target, m, signal)
          : fetchCitingMemories(m.pipe_id, signal).then((d) =>
              checkCitingList(d, m),
            ),
      setData,
      (err) => {
        if (err?.status === 503 || err?.status === 501) setData(false);
        else unavailable();
      },
    );
    return () => {
      stop();
      parent.removeEventListener("toggle", collapse);
    };
  }, [target, m, sse]);
  useLayoutEffect(() => {
    if (data && target?.back) restore.current?.focus();
  }, [data, target]);
  return html`<button
      ref=${trigger}
      aria-expanded=${!!target}
      onClick=${() => move(target ? null : {})}
    >
      ${target ? "Hide citing memories" : "Find citing memories"}
    </button>
    ${
      target &&
      html`<section
        ref=${panel}
        tabindex="-1"
        class="mx-citation"
        aria-label="Citing memories"
      >
        ${
          data === null
            ? html`<p role="status">Checking citations…</p>`
            : !data
              ? html`<p role="alert">
                  Citation lookup unavailable on this node.
                </p>`
              : target.record
                ? html`<h3>Cited the ${target.part}</h3>
                    <small
                      >${data.status} · Filed by ${data.author} ·
                      ${time(data.created_at)}</small
                    >
                    <p class="mx-full-record">${data.content}</p>
                    <small>Memory ID · ${data.id}</small>
                    <button onClick=${() => move({ back: data.id })}>
                      Back to citing memories
                    </button>`
                : html`<h3>Citing memories</h3>
                    <small
                      >Checks up to ${data.window} recent local filings for this
                      message. ID mentions are separate.</small
                    >
                    ${!data.items.length && html`<p>No visible citations in this window.</p>`}
                    ${data.items.map(
                      ({ record: n, part }) =>
                        html`<button
                          key=${n.id}
                          ref=${target.back === n.id ? restore : null}
                          class="mx-item"
                          onClick=${() => move({ record: n, part, chain: data.chain_id })}
                        >
                          <b>Cited the ${part} · ${n.status}</b
                          ><span>${n.content}</span
                          ><small
                            >Filed by ${n.author} · ${time(n.created_at)}</small
                          ><small>${n.id}</small>
                        </button>`,
                    )}`
        }
      </section>`
    }`;
}

function Completion({ message: m, unavailable, sse }) {
  const [open, show] = useState(false);
  const [data, setData] = useState(null);
  const trigger = useRef();
  const panel = useRef();
  useLayoutEffect(() => {
    if (!open) return;
    const parent = trigger.current.closest("details");
    const collapse = () => {
      if (!parent.open) show(false);
    };
    parent.addEventListener("toggle", collapse);
    panel.current.focus();
    const stop = watchEvidence(
      sse,
      async (signal) => {
        const d = await fetchCompletion(m.pipe_id, signal);
        const j = d.journal;
        if (
          [
            "pipe_id",
            "from_agent",
            "to_agent",
            "to_provider",
            "created_at",
            "completed_at",
            "completion_kind",
          ].some((k) => (m[k] ?? "") !== (d[k] ?? "")) ||
          !Number.isFinite(Date.parse(d.completed_at)) ||
          (j &&
            (!m.journal_id ||
              j.id !== m.journal_id ||
              j.status !== "committed" ||
              j.author !== "sage-system" ||
              j.domain !== "agent-pipeline" ||
              typeof j.content !== "string" ||
              !/^[a-f0-9]{64}$/.test(j.content_hash) ||
              m.completion_kind === "closed_without_reply"))
        ) {
          throw Error("Completion changed");
        }
        return d;
      },
      setData,
      () => unavailable(),
    );
    return () => {
      parent.removeEventListener("toggle", collapse);
      stop();
    };
  }, [open, m, sse]);
  return html`<button
      ref=${trigger}
      aria-expanded=${open}
      onClick=${() => {
        setData(null);
        show(!open);
        if (open) trigger.current.focus();
      }}
    >
      ${open ? "Back to message" : "Inspect completion"}
    </button>
    ${
      open &&
      html`<section
        class="mx-completion"
        ref=${panel}
        tabindex="-1"
        aria-label="Local completion"
        aria-live="polite"
      >
        ${
          !data
            ? "Checking completion…"
            : html`
                <strong>Local message history</strong>
                <small>Sent · ${time(data.created_at)}</small>
                ${data.claimed_at && html`<small>Claimed · ${time(data.claimed_at)}</small>`}
                ${data.claimed_by && html`<small>Claimed by · ${data.claimed_by}</small>`}
                <small
                  >${data.completion_kind === "closed_without_reply" ? "Closed without reply" : "Completed"}${" · " + time(data.completed_at)}</small
                >
                ${
                  data.journal
                    ? html`
                        <strong>Committed journal</strong>
                        <p>${data.journal.content}</p>
                        <small>sage-system · agent-pipeline</small>
                        <small>Memory ID · ${data.journal.id}</small>
                        <small
                          >Content hash · ${data.journal.content_hash}</small
                        >
                        <small
                          >The message records this link. It doesn’t establish
                          why an agent reached a conclusion.</small
                        >
                      `
                    : html`<small
                        >No committed journal available. Message history is
                        separate from the ledger.</small
                      >`
                }
              `
        }
      </section>`
    }`;
}

const deliveryStates = ["pending", "claimed", "completed", "expired", "failed"];

function visibleTotals(data) {
  if (
    data?.scope !== "visible_history" ||
    !data.stats ||
    Array.isArray(data.stats) ||
    typeof data.stats !== "object" ||
    Object.keys(data.stats).some((key) => !deliveryStates.includes(key)) ||
    !Number.isSafeInteger(data.total) ||
    Object.values(data.stats).some((n) => !Number.isSafeInteger(n) || n < 0) ||
    Object.values(data.stats).reduce((sum, n) => sum + n, 0) !== data.total
  )
    throw Error("Unknown message totals");
  return data;
}

// Events only wake the reader. Never substitute a stream payload for a
// permitted history read or move the user's position while they inspect it.
function DeliveryMonitor({
  sse,
  newest,
  refresh,
  unavailable,
  paused,
  pause,
  sameRows,
}) {
  const root = useRef();
  const callbacks = useRef();
  callbacks.current = { refresh, unavailable, sameRows };
  const [totals, setTotals] = useState(null);
  const started = useRef(false);

  const [held, hold] = useState(false);
  useLayoutEffect(() => {
    const dialog = root.current.closest("dialog");
    let stopped = false,
      timer,
      active,
      dirty = false,
      scheduled = false;
    function canReplace(next) {
      // A collapsed summary can keep focus while its delivery state changes.
      // Recheck the current search when the response arrives: neither move
      // nor remove a focused row to make room for an incoming message.
      if (
        next &&
        dialog.querySelector("details:focus-within") &&
        !callbacks.current.sameRows(next)
      ) {
        hold(true);
        return false;
      }
      return (
        !stopped &&
        newest &&
        !document.hidden &&
        !paused &&
        !dialog.querySelector("details[open],.mx-note[open]") &&
        dialog.scrollTop < 20
      );
    }
    function wake() {
      if (stopped || document.hidden || paused) return;
      if (active) {
        dirty = true;
        return;
      }
      if (scheduled) return;
      scheduled = true;
      clearTimeout(timer);
      timer = setTimeout(read, 450);
    }
    async function read(initial = false) {
      scheduled = false;
      if (stopped || document.hidden || (paused && !initial)) return;
      const c = (active = new AbortController());
      const timeout = setTimeout(() => c.abort(), 15000);
      const stats = fetchPipelineStats(c.signal)
        .then(visibleTotals)
        .then((data) => {
          if (!stopped) setTotals(data);
        })
        .catch((err) => {
          if (stopped) return;
          if ([401, 403].includes(err.status)) callbacks.current.unavailable();
          else setTotals(false);
        });
      const replace = canReplace();
      hold(newest && !replace);
      const messages =
        !initial && replace
          ? callbacks.current.refresh(c.signal, canReplace).catch(() => {
              if (!stopped) callbacks.current.unavailable();
            })
          : null;
      await Promise.all([stats, messages]);
      clearTimeout(timeout);
      active = null;
      if (!stopped && !document.hidden && !paused)
        timer = setTimeout(read, dirty ? 450 : 10000);
      dirty = false;
    }
    const off = sse
      ? [
          sse.on("pipeline_send", wake),
          sse.on("pipeline_complete", wake),
          sse.on("connection", ({ connected }) => {
            if (connected) wake();
          }),
        ]
      : [];
    document.addEventListener("visibilitychange", wake);
    window.addEventListener("online", wake);
    read(!started.current);
    started.current = true;
    return () => {
      stopped = true;
      active?.abort();
      clearTimeout(timer);
      off.forEach((fn) => fn());
      document.removeEventListener("visibilitychange", wake);
      window.removeEventListener("online", wake);
    };
  }, [sse, newest, paused]);
  return html`<section
    ref=${root}
    class="mx-totals"
    aria-label="Retained messages"
  >
    <div class="mx-row">
      <strong
        >${totals ? totals.total + " retained" : totals === false ? "Totals unavailable" : "Checking totals…"}</strong
      >
      <button onClick=${() => pause(!paused)}>
        ${paused ? "Resume updates" : "Pause updates"}
      </button>
    </div>
    ${totals && html`<div class="mx-counts">${deliveryStates.map((s) => html`<span><b>${totals.stats[s] ?? 0}</b> ${s}</span>`)}</div>`}
    <small
      >${paused ? "Updates paused · History access still checked" : !newest ? "Older page · Totals and access checks continue" : held ? "Reading in place · Totals and access checks continue" : "Newest page · Checks every 10 seconds"}</small
    >
  </section>`;
}

function historyFailure(retryPath, retryScan = false) {
  return { failed: true, retryPath, retryScan, hidden: document.hidden };
}

const hiddenHistory = "Message history closed when this window was hidden. Choose Try again to recheck access.";

function OlderPageRecovery({ path, load }) {
  if (!path || path.length < 2) return null;
  return html`<p>Try again checks the same older page. You can also return to the newest messages with your search and filters.</p>
    <button onClick=${() => load([""])}>Newest messages</button>`;
}

function ResetDelivery({ status, setStatus, load }) {
  if (!status) return null;
  return html`<button
    onClick=${() => {
      setStatus("");
      load([""], false, "", true);
    }}
  >
    Clear delivery filter
  </button>`;
}

function MessageSearch({
  activity,
  nearby,
  setNearby,
  compose,
  reread,
  paused,
  pause,
  sse,
  refresh,
  status,
  setStatus,
  unavailable,
  taskScope,
  sourceScope,
  page,
  record,
  go,
  query,
  setQuery,
  only,
  setOnly,
  load,
}) {
  const { index, next, path, checked, legacy } = page;
  const results = matching(index, record, query, only, status, nearby);
  function sameRows(next) {
    const rows = matching(next.index, record, query, only, status, nearby);
    return (
      rows.length === results.length &&
      rows.every(
        ({ message }, i) => message.pipe_id === results[i].message.pipe_id,
      )
    );
  }
  const filtered = !!nearby || only || !!query.trim();
  // Keep a held page in place. New arrivals may coexist with the original
  // rows, but a changed or missing row invalidates the whole reading.
  useLayoutEffect(() => {
    // An empty search can still expose a source, participants or a handoff.
    if (!index.length && !record && !page.pair && !page.participant) return;
    const rows = index.map((item) => item.message);
    return watchEvidence(
      sse,
      async (signal) => {
        const fresh = await reread(
          { path, status: legacy ? "" : status },
          signal,
        );
        const byID = new Map(
          fresh.index.map((item) => [item.message.pipe_id, item.message]),
        );
        return rows.map((row) => byID.get(row.pipe_id));
      },
      null,
      () => unavailable(),
      rows,
    );
  }, [page, sse]);
  const filter = useRef();
  useLayoutEffect(() => {
    if (page.focusFilter) filter.current?.focus();
  }, []);
  function changeStatus(value) {
    setStatus(value);
    if (!legacy) load([""], false, value, true);
  }
  return html`
    ${!record && !page.pair && !page.participant && html`<${DeliveryMonitor} sameRows=${sameRows} paused=${paused} pause=${pause} sse=${sse} newest=${path.length === 1} refresh=${refresh} unavailable=${unavailable} />`}
    ${activity && html`<div class="mx-activity-window">
      <label><input type="checkbox" checked=${!!nearby}
        onChange=${event => setNearby(event.currentTarget.checked ? activity : null)} />
        ${activity.completion ? "Completed" : "Sent"} within ${activityWindows.get(nearby?.seconds ?? 300)} of ${new Date(activity.at).toLocaleString()}
      </label>
      ${nearby && html`<label>Time before and after
        <select value=${nearby.seconds ?? 300}
          onChange=${event => setNearby({ ...activity, seconds: Number(event.currentTarget.value) })}>
          ${Array.from(activityWindows, ([value, label]) => html`<option value=${value}>${label}</option>`)}
        </select>
      </label>`}
      <small>This is when the notification arrived here. It carries no message ID. A similar time doesn’t prove a match. Pages are ordered by send time.</small>
    </div>`}
    ${page.participant?.activity_id
      ? html`<p role="status">${index.length
          ? (page.participant.activity_kind === "result" ? "Linked reply · Message ID: " : "Linked message · Message ID: ") + index[0].message.pipe_id
          : "No linked message is available in retained history."}</p>
          ${index.length > 0 && html`<small>
            ${page.participant.activity_kind === "result"
              ? (page.participant.activity_flow === "inbound" ? "Incoming reply to an outgoing message." : "Outgoing reply to an incoming message.")
              : (page.participant.activity_flow === "inbound" ? "Incoming message." : "Outgoing message.")}
            This link identifies the exchange. It doesn’t show whether anyone read it or used it to file a memory.
          </small>`}`
      : html`<div class="mx-delivery">
      <select
        title="Filter retained messages by delivery status"
        aria-label="Delivery status"
        value=${status}
        ref=${filter}
        onChange=${(e) => changeStatus(e.target.value)}
      >
        <option value="">All delivery statuses</option>
        ${deliveryStates.map((s) => html`<option value=${s}>${s[0].toUpperCase() + s.slice(1)}</option>`)}
      </select>
      ${
        !record &&
        !page.pair &&
        !page.participant &&
        html`<button onClick=${compose}>New note</button>`
      }
    </div>
    <input
      type="search"
      placeholder=${page.participant ? "Search text, replies, chains or IDs" : "Search agents, text, replies or IDs"}
      aria-label="Search loaded messages"
      value=${query}
      onInput=${(e) => setQuery(e.target.value)}
    />
    ${record && !sourceScope && (!taskScope || page.pair) && html`<label><input type="checkbox" checked=${only} onChange=${(e) => setOnly(e.target.checked)} /> Only references to this memory</label>`}
    <small role="status"
      >${status && !legacy ? "Retained history · " + status + " · " : ""}${results.length}
      of ${index.length} on this
      page${path.length === 1 ? " · Newest messages" : " · Older messages"}${checked > index.length ? " · Checked " + checked + " messages" : ""}</small
    >
    <div class="mx-message-pages">
      ${path.length > 1 && html`<button onClick=${() => load([""])}>Newest messages</button>`}
      ${path.length > 2 && html`<button onClick=${() => load(path.slice(0, -1))}>Previous page</button>`}
      ${next && html`<button class="mx-primary" onClick=${() => load([...path, next], filtered)}>${filtered ? "Search older messages" : "Older messages"}</button>`}
    </div>
    <small
      >${legacy ? "This node returned recent messages only." : !next ? (page.period ? "End of this time range." : "End of retained messages.") : filtered ? "Search checks up to 100 older messages, stopping at the first page with matches." : "Open the next 25 older messages."}</small
    >
    ${
      !sourceScope &&
      html`<p>
        ${page.visibleOnly ? "Source trails aren’t active here. Only visible text, tags and completion journals are checked. Citations aren’t verified." : taskScope || page.participant ? "An ID match alone doesn’t verify a citation." : record ? "The selected memory is checked for citations and full IDs in its text and tags. A mention is a lead, not a citation." : "A journal records completion. ID mentions in text or tags are leads, not verified citations."}
      </p>`
    }
    ${!results.length && (!index.length && path.length > 1 && !next
      ? html`<p>No messages remain on this older page for the current filters. Choose Newest messages to check recent activity.</p>`
      : html`<p>No matching messages in this view.</p>`)}
    `}
    ${results.map(
      ({ message: m, references }) =>
        html`<details key=${m.pipe_id}>
          <summary>
            ${page.participant?.activity_kind === "result" && "Original message · "}
            ${(!m.source_chain_id && !m.source_pipe_id && m.from_name) || m.from_agent || "Unknown sender"}${" → "}${(!m.destination_chain_id && m.to_name) || m.to_agent || m.to_provider || "Unknown recipient"}
            ${(page.participant || m.source_chain_id || m.destination_chain_id) && html`<small>${messageRoute(m)}</small>`}
            <small
              >${[m.intent, time(m.created_at), m.status === "completed" && m.completion_kind === "closed_without_reply" ? "Closed without reply" : m.status].filter(Boolean).join(" · ")}</small
            >
            ${nearby?.completion && html`<small>Completed · ${time(m.completed_at)}</small>`}
            ${nearby && html`<small>${timingLabel(m, nearby)}</small>`}
            ${nearby && html`<small>Message ID · ${m.pipe_id}</small>`}
            ${(sourceScope || (page.citation && page.citation.message_id === m.pipe_id)) && html`<small>${references[0].label}</small>`}
            ${taskScope && html`<small>${references.length ? references[0].label : "Participant match only · No task reference found"}</small>`}
          </summary>
          ${!nearby && html`<small>Message ID · ${m.pipe_id}</small>`}
          ${m.source_pipe_id && html`<small>Source message ID · ${m.source_pipe_id}</small>`}
          ${m.expires_at && html`<small>Delivery deadline · ${time(m.expires_at)}</small>`}
          ${m.claimed_at && html`<small>Claimed · ${time(m.claimed_at)}</small>`}
          ${m.completed_at && html`<small>${m.completion_kind === "closed_without_reply" ? "Closed without reply" : "Completed"} · ${time(m.completed_at)}</small>`}
          <small
            >From · ${m.from_agent || "Unknown"}<br />
            ${"To · " + (m.to_agent || m.to_provider || "Unknown")}</small
          >
          <p>${m.payload}</p>
          ${
            m.result &&
            html`<b>${page.participant?.activity_kind === "result" ? "Linked reply" : "Result"}</b>
              <p>${m.result}</p>`
          }
          ${!legacy && !sourceScope && !taskScope && page.participant?.direction !== "network" && networkHistoryLink(m, sse)}
          ${m.from_agent && m.to_agent && m.from_agent !== m.to_agent && !m.source_chain_id && !m.source_pipe_id && !m.destination_chain_id && html`<${CitingMemories} message=${m} sse=${sse} unavailable=${unavailable} />`}
          ${localCompletion(m) && m.completed_at && html`<${Completion} message=${m} sse=${sse} unavailable=${unavailable} />`}
          ${!sourceScope && references.map(({ record: n, label }) => (taskScope ? html`<small>${label} · ${n.id}</small>` : html`<button class="mx-item" onClick=${() => go(n.id)}><b>${label} →</b><span>${n.content}</span><small>${n.id}</small></button>`))}
        </details>`,
    )}
  `;
}

// The pipeline and task board are separate permission surfaces. Recheck
// the exact local event before searching and again before showing results.
async function taskMessages(record, scope, attempt, signal) {
  async function check() {
    const task = await taskSnapshot(record, true, signal, scope.boundaries);
    if (scope.event) {
      const current = task.changes?.find(
        (c) => c.sequence === scope.event.sequence,
      );
      if (
        !current ||
        Object.keys(scope.event).some(
          (key) => current[key] !== scope.event[key],
        )
      )
        throw Error("Handoff changed");
    }
    return task;
  }
  const task = await check();
  const source = { ...record, content: task.content, memory_type: "task" };
  const page = await messagePage(
    [source],
    source,
    { ...attempt, period: eventWindow(scope) },
    signal,
    scope.event && participants(scope.event),
  );
  if ((await check()).content !== task.content) throw Error("Task changed");
  return page;
}

async function trailEvidence(target, read, scope, attempt, signal, boundaries) {
  const source = await read(target, signal);
  const record = {
    id: source.id,
    domain: source.domain,
    agent: source.author,
    [trailRoot]: source.author === "CEREBRUM Root",
    content: source.content,
    expectedContent: source.content,
  };
  const data = scope
    ? await taskMessages(record, scope, attempt, signal)
    : await taskSnapshot(record, true, signal, boundaries);
  const after = await read(target, signal);
  if (
    ["author", "domain", "content", "created_at"].some(
      (k) => source[k] !== after[k],
    )
  )
    throw Error("Source changed");
  return { data, source: record };
}

// Network conversations read local history only. Only a local selection can compose a note.
export function LocalAgentMessages({ agentID, sse, remote, label = "View conversation" }) {
  const [mode, open] = useState(null);
  const opener = useRef();
  const sequence = useRef(0);
  function begin(event, direction) {
    opener.current = event.currentTarget;
    show(direction);
  }
  function show(direction, messageID) {
    open({ openID: ++sequence.current, direction, messageID, participant: { agent_id: agentID, direction, ...remote } });
  }
  function close() {
    open(null);
    requestAnimationFrame(() => opener.current?.focus());
  }
  useLayoutEffect(() => {
    if (!mode) return;
    const off = ["access", "recovery"].map(name => sse?.on(name, close));
    return () => off.forEach(stop => stop?.());
  }, [sse, mode]);
  return html`<div class="fc-local-messages">
    ${remote ? html`<button class="btn" onClick=${e => begin(e, "network")}>${label}</button>` : html`
    <button class="btn btn-primary" onClick=${e => begin(e, "note")}>Message local agent</button>
    <button class="btn" onClick=${e => begin(e, "received")}>Received messages</button>
    <button class="btn" onClick=${e => begin(e, "sent")}>Sent messages</button>`}
    ${mode && html`<div class="memory-explorer mx-board-overlay">
      ${mode.direction === "note"
        ? html`<${OperatorNote} localAgentID=${agentID} close=${close}
            find=${messageID => show("received", messageID)} />`
        : html`<${Evidence} key=${mode.openID} request=${{
            kind: "messages", messageID: mode.messageID,
            participant: mode.participant,
          }} records=${[]} sse=${sse} close=${close} />`}
    </div>`}
  </div>`;
}

// Keep positions and identities only. Recheck the path even when the task
// has left the board or the user is searching an older handoff.
async function editedEvidence(path, scope, params, signal, boundaries) {
  const current = path.at(-1).record;
  const verifyPath = () => Promise.all(path.map(async ({ from, link }) => {
    const prior = await taskSnapshot(from, false, signal);
    if (!confirmsEdit(prior, link)) throw Error("Task edit no longer visible");
  }));
  const [card] = await Promise.all([
    taskSnapshot(current, true, signal, boundaries),
    verifyPath(),
  ]);
  if (current.root !== !!card.agent_is_root) throw Error("Task author changed");
  const source = { ...current, content: card.content, expectedContent: card.content };
  const data = scope ? await taskMessages(source, scope, params, signal) : card;
  // A search can span several message pages. Do not reveal its results
  // if an earlier edit was withdrawn while those pages were in flight.
  if (scope) await verifyPath();
  if (current.root) source.agent = "CEREBRUM Root";
  return { source, data };
}

function Evidence({ request, records, close, select, sse, trail, readSource }) {
  const modal = useRef();
  const dialog = trail?.dialog || modal;
  const renderCard = preactHooks.useContext(TaskCardContext);
  const [card, showCard] = useState(false);
  const [scope, setScope] = useState(null);
  const [history, setHistory] = useState({ change: [], notice: [] });
  const boundaries = {
    change: history.change.at(-1),
    notice: history.notice.at(-1),
  };
  function move(kind, path) {
    restore.current = kind;
    setHistory({ ...history, [kind]: path });
    load();
  }
  const restore = useRef(null);
  const [state, setState] = useState({ loading: true });
  const { kind, pair, taskID } = request;
  const [lookup, setLookup] = useState(null);
  const participant = lookup?.participant || request.participant;
  const activityTask = useRef(null);
  const target = request.record || activityTask.current;
  const network = participant?.direction === "network";
  const titleID = network ? "mx-network-history-title" : "mx-evidence-title";
  const [edits, setEdits] = useState([]);
  const linked = edits.length > 0;
  const record = trail || linked ? state.source : target;
  const navigation = {
    visited: new Set([target?.id, ...edits.map(step => step.record.id)]),
    full: edits.length >= maxEditSteps,
    follow(task, link, other) {
      if (this.full || this.visited.has(other.id)) return;
      const from = edits.at(-1)?.record || {
        id: task.memory_id, domain: task.domain_tag, agent: task.submitting_agent,
      };
      const next = { id: other.id, domain: from.domain, agent: other.agent, root: other.root, [editLink]: link };
      setEdits([...edits, { from, link, history, record: next }]);
      setHistory({ change: [], notice: [] });
      load();
    },
  };
  function previousTask() {
    const prior = edits.at(-1);
    restore.current = "edit-" + prior.link.sequence;
    setHistory(prior.history);
    setEdits(edits.slice(0, -1));
    load();
  }
  const pin = useRef(null);
  const [status, setStatus] = useState("");
  const [query, setQuery] = useState(request.messageID || "");
  const [nearby, setNearby] = useState(request.activity);
  const [only, setOnly] = useState(!!target);
  const [paused, pause] = useState(false);
  const [composing, compose] = useState(false);
  const [attempt, retry] = useState({ path: [""] });
  async function refresh(signal, canReplace) {
    const data = await messagePage(
      records,
      null,
      { path: [""], status },
      signal,
    );
    if (!signal.aborted && canReplace(data))
      setState((current) => (current.data ? { data } : current));
  }
  function load(
    path = [""],
    scan = false,
    delivery = status,
    focusFilter = false,
  ) {
    setState({ loading: true });
    retry({ path, scan, query, only, status: delivery, focusFilter, nearby });
    dialog.current.scrollTop = 0;
    dialog.current.querySelector("h2").focus({ preventScroll: true });
  }
  useLayoutEffect(() => {
    const el = dialog.current;
    if (trail) return el.querySelector("h2").focus();
    el.showModal();
    return () => el.close();
  }, []);
  async function readPage(params, signal) {
    if (linked) {
      if (trail) await trail.read(target, signal);
      const result = await editedEvidence(edits, scope, params, signal, boundaries);
      if (trail) await trail.read(target, signal);
      return result;
    }
    if (trail)
      return trailEvidence(
        target,
        trail.read,
        scope,
        params,
        signal,
        boundaries,
      );
    if (scope) return taskMessages(record, scope, params, signal);
    if (taskID) {
      // Only the permission-checked card can identify an off-map task.
      // Pin it across retries, history pages, board edits and message searches.
      const t = activityTask.current
        ? await fetchTaskOwnership(taskID, true, signal, boundaries)
        : await firstActivityCard(taskID, signal, () =>
            setState({ loading: true, checkingTask: true }));
      if (signal.aborted || typeof t.domain_tag !== "string" || !t.domain_tag ||
          typeof t.submitting_agent !== "string" || !t.submitting_agent ||
          typeof t.content !== "string" || !t.content.trim())
        throw Error("Task unavailable");
      const source = activityTask.current || {
        id: taskID, agent: t.submitting_agent, domain: t.domain_tag,
        content: t.content, expectedContent: t.content,
      };
      const data = checkedTask(source, t, true, boundaries);
      activityTask.current = source;
      return data;
    }
    if (kind === "task") return taskSnapshot(record, false, signal, boundaries);
    if (record && readSource) {
      return sourceMessages(
        pin.current || { id: record.id, kind: "messages" },
        readSource,
        params,
        signal,
        record,
        records,
      ).then((result) => {
        if (!signal.aborted) pin.current = result.pin;
        return result.page;
      });
    }
    return messagePage(records, record, params, signal, pair, participant);
  }
  async function reread(params, signal) {
    const fresh = await readPage(params, signal);
    if (
      fresh.visibleOnly !== state.data?.visibleOnly ||
      !sameCitation(fresh.citation, state.data?.citation)
    )
      throw Error("Citation changed");
    return trail || linked ? fresh.data : fresh;
  }
  useLayoutEffect(() => {
    if (card) return;
    return readEvidence(
      sse,
      (signal) => readPage(attempt, signal),
      (data) => setState(trail || linked ? data : { data }),
      () =>
        setState(scope || kind !== "task"
          ? historyFailure(attempt.path, attempt.scan)
          : { failed: true }),
      { repeat: kind === "task" && !scope },
    );
  }, [attempt, kind, request.record, taskID, pair, participant, card, scope, sse, edits]);
  useLayoutEffect(() => {
    if (state.failed && !composing) dialog.current.querySelector("h2").focus();
    if (restore.current === "period" && !state.loading) {
      restore.current = null;
      periodPicker.current?.focus();
      return;
    }
    if (!restore.current || scope || state.loading) return;
    const button = dialog.current.querySelector(
      `[data-event="${restore.current}"]`,
    );
    restore.current = null;
    button?.focus({ preventScroll: true });
    button?.scrollIntoView({ block: "center" });
  }, [scope, state, composing]);
  const periodPicker = useRef(null);
  function changePeriod(period) {
    restore.current = "period";
    setScope({ ...scope, period });
    load();
  }
  function searchTask(event) {
    setStatus("");
    setQuery("");
    setOnly(!event);
    setScope({ event, boundaries });
    load([""], false, "");
  }
  function backToHistory() {
    restore.current = scope.event?.sequence || "task";
    setScope(null);
    load();
  }
  function switchView(next) {
    setState({ loading: true });
    showCard(next);
    dialog.current.scrollTop = 0;
    dialog.current.querySelector("h2").focus({ preventScroll: true });
  }
  function go(id) {
    dialog.current.close();
    select(id);
  }
  const body = html`
    <div class="mx-row">
      <h2 id=${titleID} tabindex="-1">
        ${participant ? (network ? "Network conversation" : participant.direction === "sent" ? "Sent messages" : "Received messages") : scope ? "Task messages" : card ? "Task board card" : kind === "task" ? "Task ownership" : "Agent messages"}
      </h2>
      ${trail && !linked && !scope && html`<button onClick=${trail.back}>Back to source trail</button>`}
      <${ExplorerLock} />
      <button onClick=${() => dialog.current.close()}>Close</button>
    </div>
    ${lookup && html`<button disabled=${state.loading} onClick=${() => {
      restore.current = "traffic-link";
      setLookup(null);
      setStatus(lookup.status);
      setQuery(lookup.query);
      load(lookup.path, false, lookup.status);
    }}>Back to conversation</button>`}
    ${taskID && !linked && !scope && !card && state.data && html`<small>Current ownership. The notification doesn’t identify which change occurred.</small>`}
    ${linked && !scope && html`<button onClick=${previousTask}>Back to previous task</button>
      ${state.data && html`<small>${edits.length === 1 ? "Following one local edit" : "Following " + edits.length + " local edits"} · Read only</small>`}`}
    ${
      scope &&
      html`<button onClick=${backToHistory}>Back to ownership</button>
        ${
          state.data &&
          (scope.event
            ? html`<p>
                  <strong>${changeTitle(scope.event)}</strong><br />
                  ${"Local event " + scope.event.sequence} ·
                  ${time(scope.event.recorded_at)}
                </p>
                <small>Local messages · ${state.data.pair.join(" ↔ ")}</small>
                <small
                  >Messages involving these participants may concern other work.
                  Filter by when the original message was sent, not when it was
                  answered.</small
                >
                <label class="mx-delivery"
                  >Sent around this change
                  <select
                    ref=${periodPicker}
                    value=${scope.period || ""}
                    onChange=${(e) => changePeriod(e.target.value)}
                  >
                    <option value="">All retained messages</option>
                    <option value="before">24 hours before</option>
                    <option value="after">24 hours after</option>
                  </select>
                </label>
                ${state.data.period && html`<small>From ${time(state.data.period.sent_from)} until just before ${time(state.data.period.sent_before)} · Local time</small>`}`
            : html`<p>
                Messages that mention this task’s ID or are named in the task.
              </p>`)
        } `
    }
    ${
      participant &&
      !state.failed &&
      html`<p>Local agent · ${participant.agent_id}</p>
        ${network && html`<p>Remote agent · ${participant.peer_id}<br/>Network · ${participant.remote_chain_id}</p>
          ${request.fromTraffic && !lookup && html`<small>This view shows the conversation, not a specific message.</small>
            ${request.fromTraffic.activity_id?.trim() && state.data && html`<button data-event="traffic-link" onClick=${() => {
              setLookup({ participant: { ...request.participant, ...request.fromTraffic }, path: state.data.path, status, query });
              setStatus("");
              setQuery("");
              load([""], false, "");
            }}>Find linked message</button>`}`}
          ${!lookup && html`<small>Both directions on this SAGE, including earlier exchanges. This history doesn’t tell you whether the networks are still connected.</small>`}`}
        <small
          >Retained history only. Opening a message doesn’t claim it or mark it
          read.</small
        >`
    }
    ${
      pair &&
      !state.failed &&
      html`<p>Local messages · ${pair[0]} ↔ ${pair[1]}</p>
        <small>References resolve against the current memory map.</small>`
    }
    ${
      record &&
      !card &&
      state.data &&
      !state.failed &&
      html`<p>${record.content}</p>
        <small
          >${"Filed by " + (record.agent_label || record.agent || "Unknown")}${record.agent_label && record.agent ? " (" + record.agent + ")" : ""}<br />
          Memory ID: ${record.id}</small
        >`
    }
    ${
      card
        ? html`<button onClick=${() => switchView(false)}>
              Back to ownership</button
            >${renderCard(record)}`
        : state.loading
          ? html`<p role="status">${state.checkingTask ? "Checking ownership again… New tasks can take a few seconds to appear." : "Loading…"}</p>`
          : html` ${state.failed ? html`<p role="alert">${state.hidden ? hiddenHistory : state.retryPath ? "This message history changed or could no longer be verified. Check your connection and reload the page of messages." : "The task may have changed, or SAGE couldn’t verify its ownership. Check your connection and access, then choose Try again."}</p>` : kind === "task" && !scope ? html`<${TaskDetails} navigation=${navigation} task=${state.data} sse=${sse} search=${searchTask} history=${history} move=${move} />` : html`<${MessageSearch} activity=${request.activity} nearby=${nearby} setNearby=${setNearby} compose=${() => compose(true)} reread=${reread} paused=${paused} pause=${pause} sse=${sse} refresh=${refresh} status=${status} setStatus=${setStatus} unavailable=${() => setState(historyFailure(state.data.path))} taskScope=${!!scope} page=${state.data} record=${record} go=${go} query=${query} setQuery=${setQuery} only=${only} setOnly=${setOnly} load=${load} />`}
              ${kind === "task" && !scope && !trail && !linked && renderCard && state.data && html`<button class="mx-primary" onClick=${() => switchView(true)}>Open board card</button>`}
              ${state.failed && html`<${OlderPageRecovery} path=${state.retryPath} load=${load} />`}
              ${state.failed && (scope || kind !== "task") && html`<${ResetDelivery} status=${status} setStatus=${setStatus} load=${load} />`}
              ${
                state.failed &&
                !scope &&
                (boundaries.change || boundaries.notice) &&
                html`<button
                  onClick=${() => {
                    setHistory({ change: [], notice: [] });
                    load();
                  }}
                >
                  Latest ownership
                </button>`
              }
              <button onClick=${() => load(state.retryPath, state.retryScan)}>
                ${state.failed ? "Try again" : "Refresh records"}
              </button>`
    }
  `;
  if (trail) return body;
  return html`<dialog
    class="mx-evidence"
    ref=${dialog}
    aria-labelledby=${titleID}
    onClose=${(event) => {
      // An interrupted board unmounts its child dialog. Its queued close
      // must not trigger a new read before the connection is restored.
      if (event.currentTarget.isConnected && event.target === event.currentTarget) close();
    }}
  >
    ${body}
    ${
      composing &&
      html`<${OperatorNote}
        close=${() => compose(false)}
        find=${(id) => {
          compose(false);
          setStatus("");
          setQuery(id);
          setNearby(null);
          load([""], false, "");
        }}
      />`
    }
  </dialog>`;
}

async function sourceMessages(
  target,
  read,
  attempt,
  signal,
  selected,
  records,
) {
  let source;
  try {
    source = await read(target, signal);
  } catch (error) {
    if (!selected || target.hash || !error.lineageInactive) throw error;
    const page = await messagePage(records, selected, attempt, signal);
    page.visibleOnly = true;
    return { page };
  }
  const pin = { ...target, chain: source.chain, hash: source.content_hash };
  if (
    selected &&
    (source.status !== "committed" ||
      source.domain !== selected.domain ||
      source.author !==
        (selected.agent_is_root ? "CEREBRUM Root" : selected.agent))
  )
    throw Error("Selected memory changed");
  // Search the full verified text without replacing the visible map excerpt.
  const record = {
    ...(selected || { id: source.id, content: source.content }),
    fullSource: !selected,
    sourceTokens: ids(source.content),
    citation: source.citation,
  };
  const candidates = [
    record,
    ...(records || []).filter((n) => n.id !== source.id),
  ];
  const page = await messagePage(candidates, record, attempt, signal);
  // Require both independent reads. Only request the cited text when the
  // authorized history page already contains that exact message.
  const cited =
    source.citation &&
    page.index.filter(
      ({ message }) => message.pipe_id === source.citation.message_id,
    );
  const after = await read(pin, signal, !!cited?.length);
  if (
    !sameCitation(source.citation, after.citation) ||
    (cited?.length &&
      (cited.length !== 1 ||
        !citationMatches(after.citation, cited[0].message))) ||
    ["author", "domain", "status", "content", "created_at"].some(
      (k) => source[k] !== after[k],
    )
  )
    throw Error("Source changed");
  // The map can widen to all results; a source trail never does.
  if (!selected)
    page.index = page.index.filter((item) => item.references.length);
  page.citation = source.citation;
  return {
    pin,
    page,
    author: source.author,
    status: source.status,
    citation: source.citation,
  };
}

// The source may sit outside the map. Keep only the pinned identity between
// searches and never display a page until the same source is still readable.
export function TrailMessages({ target, read, focus, sse }) {
  const [query, setQuery] = useState(""),
    [status, setStatus] = useState("");
  const [attempt, retry] = useState({ path: [""] });
  const [state, set] = useState(null);
  function load(
    path = [""],
    scan = false,
    delivery = status,
    focusFilter = false,
  ) {
    set(null);
    retry({ path, scan, query, status: delivery, only: true, focusFilter });
    focus();
  }
  function search(attempt, signal) {
    return sourceMessages(target, read, attempt, signal);
  }
  useLayoutEffect(() => {
    return readEvidence(
      sse,
      (signal) => search(attempt, signal),
      set,
      () => set(historyFailure(attempt.path, attempt.scan)),
    );
  }, [target, attempt, read, sse]);
  if (state === null)
    return html`<p role="status">
      Checking the source and its message references…
    </p>`;
  if (!state || state.retryPath)
    return html`<p role="alert">
        ${state?.hidden ? hiddenHistory : "Couldn’t verify the source or its messages. Check access and try again."}
      </p>
      <${OlderPageRecovery} path=${state.retryPath} load=${load} />
      <${ResetDelivery} status=${status} setStatus=${setStatus} load=${load} />
      <button onClick=${() => load(state.retryPath, state.retryScan)}>
        Try again
      </button>`;
  return html`<p>
      <strong
        >${state.status === "challenged" ? "Challenged source" : "Committed record"}</strong
      >
      · Filed by ${state.author || "Unknown"}
    </p>
    <small>Memory ID · ${target.id}</small>
    <p>
      A citation identifies the request or reply the filer chose. Other matches
      are ID mentions only. Neither proves the conclusion is correct.
    </p>
    <${MessageSearch}
      sse=${sse}
      reread=${async (params, signal) => {
        const fresh = await search(params, signal);
        if (
          fresh.author !== state.author ||
          fresh.status !== state.status ||
          !sameCitation(fresh.citation, state.citation)
        )
          throw Error("Source changed");
        return fresh.page;
      }}
      page=${state.page}
      record=${target}
      sourceScope=${true}
      only=${true}
      query=${query}
      setQuery=${setQuery}
      status=${status}
      setStatus=${setStatus}
      unavailable=${() => {
        set(historyFailure(state.page.path));
        focus();
      }}
      load=${load}
    />
    <button onClick=${() => load()}>Refresh messages</button>`;
}

export { Evidence };
