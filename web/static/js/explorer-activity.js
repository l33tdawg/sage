import { fetchGovProposalDetail } from "./api.js?v=1";
import { filingLabel } from "./memory-thread.js?v=2";

const { useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;
const kinds = {
  remember: ["Memory", "Memory submitted"],
  recall: ["Retrieval", "Memory recall"],
  search: ["Retrieval", "Keyword search"],
  hybrid: ["Retrieval", "Hybrid search"],
  forget: ["Memory", "Memory review updated"],
  reinstate: ["Memory", "Reinstatement requested"],
  cocommit: ["Memory", "Joint memory committed"],
  consensus: ["Memory", "Memory corroborated"],
  vote: ["Governance", "Memory vote recorded"],
  governance: ["Governance", "Governance updated"],
  block: ["Chain", "Block minted"],
  pipeline_send: ["Messages", "Message queued"],
  connectome: ["Messages", "Local message sent"],
  pipeline_complete: ["Messages", "Message completed"],
  task: ["Tasks", "Task board updated"],
  agent: ["System", "Agent directory updated"],
  import: ["System", "Import activity"],
  update: ["System", "Update activity"],
  redeploy: ["System", "Network change"],
  access: ["System", "Access updated"],
  recovery: ["System", "Local recovery updated"],
};
const retrievals = ["recall", "search", "hybrid"];
const groups = [...new Set(Object.values(kinds).map(([group]) => group))];
const actions = new Map([["propose", "Proposal submitted"], ["vote", "Proposal vote recorded"],
  ["cancel", "Proposal cancelled"], ["domain_reassign", "Domain reassigned"]]);

function proposalKey(data) {
  return ["propose", "vote", "cancel"].includes(data?.action) &&
    typeof data.proposal_id === "string" && /^[a-f0-9]{32}$/.test(data.proposal_id) ? data.proposal_id : null;
}

function blockProposals(data) {
  const changes = data.proposal_changes;
  if (!Array.isArray(changes) || changes.length > Math.min(8, data.transactions)) return [];
  const records = new Map();
  for (const change of changes) {
    const id = proposalKey(change);
    if (!id) continue;
    if (!records.has(id)) records.set(id, new Set());
    records.get(id).add(actions.get(change.action));
  }
  return Array.from(records, ([id, labels]) => ({ id, label: [...labels].join(" · ") }));
}

// Older nodes provide height and count only. Do not label a notification
// with the hash of a newer chain tip or infer a link from adjacent rows.
function blockHeader(data) {
  const hash = value => typeof value === "string" && /^[A-F0-9]{64}$/.test(value);
  const stamp = data.block_time;
  if (!hash(data.block_hash) || typeof stamp !== "string" ||
      !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?Z$/.test(stamp) ||
      !Number.isFinite(Date.parse(stamp)) ||
      new Date(stamp).toISOString().slice(0, 19) !== stamp.slice(0, 19)) return null;
  return { hash: data.block_hash, previous: hash(data.previous_hash) ? data.previous_hash : null,
    height: data.height, stamp,
    proposals: blockProposals(data),
    more: data.more_proposal_changes === true && data.proposal_changes?.length === 8,
    // CometBFT applies validator updates two blocks after execution.
    effective: data.validator_update === true && BigInt(data.height) <= 9223372036854775805n
      ? String(BigInt(data.height) + 2n) : null };
}

function blockDetails(block) {
  return html`<details class="mx-live-block">
    <summary>Block details · #${block.height}</summary>
    <dl>
      ${block.effective && html`<dt>Validator change</dt><dd>Voting power changes at block #${block.effective}.</dd>`}
      <dt>Block time (UTC)</dt><dd><code>${block.stamp}</code></dd>
      <dt>Block hash</dt><dd><code>${block.hash}</code></dd>
      ${block.previous && html`<dt>Previous block hash</dt><dd><code>${block.previous}</code></dd>`}
    </dl>
    <small>Compare these hashes with the ledger. The time in the log is when this device heard about the block. The count doesn’t tell you which actions succeeded.</small>
  </details>`;
}

const proposalStates = new Map([
  ["voting", "Open for voting"], ["executed", "Executed"], ["rejected", "Rejected"],
  ["expired", "Expired"], ["cancelled", "Cancelled"],
]);
const proposalKinds = new Map([
  ["add_validator", "Add a validator"], ["remove_validator", "Remove a validator"],
  ["update_power", "Change voting power"], ["domain_reassign", "Transfer domain ownership"],
  ["upgrade", "Network upgrade"], ["memory_domain_repair", "Repair memory domains"],
  ["scope_action", "Change access scope"], ["memory_taint", "Memory review"],
]);

// The notification identifies a record to check, not its outcome. Keep only
// reviewed display fields from the operator read, never the proposal payload.
function ProposalStatus({ id, label, rosterAction, revision, live }) {
  const [result, show] = useState(null);
  const request = useRef(null);
  useLayoutEffect(() => () => request.current?.abort(), []);
  // A matching notice can prompt a read, never establish the outcome.
  // Execution or expiry may also happen without another proposal event.
  const checkedRevision = useRef(revision);
  useLayoutEffect(() => {
    if (!live || !result?.voting) return;
    const automatic = new AbortController();
    const timer = setTimeout(() => check(automatic), revision > checkedRevision.current ? 300 : 10000);
    return () => {
      clearTimeout(timer);
      automatic.abort();
    };
  }, [live, result, revision]);
  async function check(background) {
    checkedRevision.current = revision;
    request.current?.abort();
    const controller = background || new AbortController();
    request.current = controller;
    if (!background) show(null);
    try {
      const { proposal } = await fetchGovProposalDetail(id, controller.signal);
      if (controller.signal.aborted) return;
      const status = proposalStates.get(proposal?.status);
      const height = proposal?.executed_height;
      if (!status || proposal.proposal_id !== id) throw Error("Unverified proposal");
      const executed = proposal.status === "executed" && Number.isSafeInteger(height) && height > 0 ? height : null;
      show({
        voting: proposal.status === "voting",
        status, operation: proposalKinds.get(proposal.operation) || "Governance change",
        executed,
        scheduled: executed && ["add_validator", "remove_validator", "update_power"].includes(proposal.operation)
          ? String(BigInt(executed) + 2n) : null,
        checked: new Date().toLocaleTimeString(),
      });
    } catch {
      if (!controller.signal.aborted) show({ unavailable: true });
    }
  }
  return html`<details class="mx-live-block" onToggle=${event => {
    if (event.currentTarget.open) check();
    else {
      request.current?.abort();
      show(null);
    }
  }}>
    <summary>${label && label + " · "}Check proposal status</summary>
    <div role="status">
      ${!result ? "Checking this SAGE…" : result.unavailable
        ? "Couldn’t verify the proposal. It may be unavailable or you may no longer have access."
        : html`<dl>
          <dt>${result.operation}</dt><dd>${result.status}</dd>
          ${result.executed && html`<dt>Execution block</dt><dd>#${result.executed}</dd>`}
          ${result.scheduled && html`<dt>Scheduled voting change</dt><dd>#${result.scheduled}</dd>`}
          <dt>Proposal ID</dt><dd><code>${id}</code></dd>
        </dl>`}
    </div>
    ${result?.checked && html`<small>Checked on this SAGE at ${result.checked}.</small>`}
    ${result?.voting && html`<small>${live ? "Checking automatically while voting is open." : "Automatic checks paused."}</small>`}
    <small>Checked separately from the notification. This record can lag behind the chain. Execution and activation can happen at different blocks.</small>
    <div class="mx-row">
      <button type="button" onClick=${() => check()}>Refresh status</button>
      ${result?.scheduled && rosterAction(result.scheduled)}
    </div>
  </details>`;
}

// Keep only fixed labels, bounded counters, block identifiers and a lookup key.
// Never render event text, queries, message bodies or transaction attributes.
function entry(type, event, sequence) {
  const [group, name] = kinds[type];
  let label = name;
  const data = event?.data;
  let block = null;
  if (type === "block") {
    if (typeof data?.height !== "string" || !/^[1-9]\d{0,18}$/.test(data.height) ||
        !Number.isSafeInteger(data.transactions) || data.transactions < 0) return null;
    block = blockHeader(data);
    if (block?.proposals.length) label = "Governance · " + label;
    if (block?.effective) label = "Validator change scheduled for #" + block.effective + " · " + label;
    label += " · #" + data.height + " · " + data.transactions +
      (data.transactions === 1 ? " transaction" : " transactions");
  }
  if (type === "governance") label = actions.get(data?.action) || name;
  let retrieval = null;
  if (group === "Retrieval") {
    retrieval = type;
    const content = typeof event?.content === "string" ? event.content : "";
    const count = /^([1-9]\d{0,8}) memories$/.exec(content)?.[1];
    label += count ? " · " + count + (count === "1" ? " result" : " results") : " · Count unavailable";
  }
  const key = type === "remember" && typeof event?.memory_id === "string" &&
    event.memory_id.length <= 128 ? event.memory_id : null;
  // Reordering the board has no single task. An ID is a lookup hint only.
  const taskID = type === "task" && typeof event?.memory_id === "string" &&
    /^[A-Za-z0-9_-]{1,128}$/.test(event.memory_id) ? event.memory_id : null;
  const proposalID = type === "governance" ? proposalKey(data) : null;
  return { group, label, retrieval, key, taskID, proposalID, sequence, at: new Date(), block, completion: type === "pipeline_complete" };
}

function RetrievalBreakdown({ events, method, select }) {
  const totals = { recall: 0, search: 0, hybrid: 0 };
  for (const event of events) if (event.retrieval) totals[event.retrieval]++;
  const total = totals.recall + totals.search + totals.hybrid;
  return html`<div class="mx-retrieval">
    <small>Retrieval notifications · ${total} in this log. Choose a method to narrow the list. Choose it again to show all three.</small>
    <div role="group" aria-label="Retrieval method">
      ${retrievals.map(type => html`<button type="button" key=${type}
        aria-pressed=${type === method} onClick=${() => select(type === method ? "" : type)}>
        <span>${kinds[type][1]}</span><strong>${totals[type]}</strong>
        <i aria-hidden="true" style=${{ width: (total ? 100 * totals[type] / total : 0) + "%" }}></i>
      </button>`)}
    </div>
    <small>Searches with no results stay private. The log omits search terms and the memories returned.</small>
  </div>`;
}

export function ExplorerActivity({ sse, snapshot, inspect, checkRoster, paused }) {
  const [rows, publish] = useState([]);
  const [held, hold] = useState(null);
  const [filter, choose] = useState("");
  const [method, selectMethod] = useState("");
  const [online, connect] = useState(sse.connected && !document.hidden);
  const summary = useRef();
  const list = useRef();
  // Capture focus before Preact removes a row. An access reset or a burst
  // can retire an open detail while the operator is reading it.
  const active = document.activeElement;
  const focusedRow = list.current?.contains(active) && active !== list.current ? active : null;
  useLayoutEffect(() => {
    if (focusedRow && !focusedRow.isConnected && document.activeElement === document.body &&
        !document.hidden && !paused)
      summary.current?.focus({ preventScroll: true });
  });
  const [expanded, expand] = useState(false);
  const rosterOpener = useRef(null);
  useLayoutEffect(() => {
    if (paused || !rosterOpener.current) return;
    // A burst can evict the opener before the native dialog restores focus.
    // Leave focus alone if the browser or the user already moved it.
    const opener = rosterOpener.current;
    rosterOpener.current = null;
    if (document.activeElement === document.body)
      (opener.isConnected ? opener : summary.current)?.focus();
  }, [paused]);
  useLayoutEffect(() => {
    let sequence = 0, buffer = [], timer, live = sse.connected && !document.hidden;
    function reset(connected) {
      clearTimeout(timer);
      timer = null;
      buffer = [];
      live = connected && !document.hidden;
      connect(live);
      hold(null);
      selectMethod("");
      publish([]);
    }
    const subscriptions = Object.keys(kinds).map(type => sse.on(type, event => {
      if (!live) return;
      if (["access", "forget", "recovery"].includes(type)) reset(true);
      const item = entry(type, event, sequence + 1);
      if (!item) return;
      sequence++;
      buffer.unshift(item);
      if (buffer.length > 100) buffer.pop();
      if (!timer) timer = setTimeout(() => {
        timer = null;
        publish(buffer.slice());
      }, 100);
    }));
    subscriptions.push(sse.on("connection", state => reset(state.connected)));
    const visibility = () => reset(sse.connected);
    const offline = () => reset(false);
    document.addEventListener("visibilitychange", visibility);
    window.addEventListener("offline", offline);
    window.addEventListener("online", visibility);
    return () => {
      clearTimeout(timer);
      subscriptions.forEach(off => off());
      document.removeEventListener("visibilitychange", visibility);
      window.removeEventListener("offline", offline);
      window.removeEventListener("online", visibility);
    };
  }, [sse]);
  const stateLabel = !online ? "Activity offline" : held ? "Display paused" : "Live activity";
  const events = held || rows;
  const latest = events[0];
  const pending = (rows[0]?.sequence || 0) - (latest?.sequence || 0);
  const shown = events.filter(e => !filter || (e.group === filter && (!method || e.retrieval === method)) ||
    (filter === "Governance" && (e.block?.effective || e.block?.proposals.length)));
  const revisions = new Map();
  for (const event of events) {
    if (event.proposalID && !revisions.has(event.proposalID))
      revisions.set(event.proposalID, event.sequence);
    for (const { id } of event.block?.proposals || [])
      if (!revisions.has(id)) revisions.set(id, event.sequence);
  }
  const autoCheck = online && !held && !paused;
  const records = new Map(snapshot?.entries?.map(n => [n.id, n]));
  const describe = e => {
    const record = records.get(e.key);
    return record ? "Memory committed · " + filingLabel(record) : e.label;
  };
  function rosterAction(height) {
    if (!checkRoster) return null;
    return html`<button type="button" aria-label=${"Check voting power · #" + height}
      onClick=${event => {
        rosterOpener.current = event.currentTarget;
        event.currentTarget.focus({ preventScroll: true });
        checkRoster(height);
      }}>Check voting power</button>`;
  }
  function action(e) {
    if (expanded && e.block?.effective) return rosterAction(e.block.effective);
    const messages = e.group === "Messages";
    const loaded = records.has(e.key);
    // A submission may be pending or outside the bounded graph. Its ID
    // can start a local check, but never establishes visibility or status.
    const checkable = e.key && /^[A-Za-z0-9_-]{1,128}$/.test(e.key);
    if (!expanded || !snapshot || (!messages && !e.taskID && !loaded && !checkable)) return null;
    const label = e.taskID ? "View ownership" : messages ? "Search near this time"
      : loaded ? "View source trail" : "Check for source trail";
    return html`<button type="button"
      aria-label=${label + " · " + describe(e) + " · " + e.at.toLocaleTimeString()}
      onClick=${event => {
        const opener = event.currentTarget;
        const target = e.taskID ? { taskID: e.taskID } : messages
          ? { activity: { at: e.at.getTime(), completion: e.completion, sequence: e.sequence } }
          : { id: e.key };
        inspect.current?.(target, () => (opener.isConnected ? opener : summary.current)?.focus());
      }}>${label}</button>`;
  }
  function toggle() {
    if (expanded) hold(null);
    expand(!expanded);
  }
  return html`<div class="mx-live-feed" data-tour="activity"
    onKeyDown=${e => {
      if (e.key === "Escape" && expanded) {
        e.preventDefault();
        e.stopPropagation();
        toggle();
        summary.current.focus();
      }
    }}>
    <div class="mx-live-bar" onClick=${toggle}>
      <button type="button" class="mx-live-toggle" ref=${summary}
        aria-expanded=${expanded} aria-controls="mx-live-log" aria-describedby="mx-live-latest"
        onClick=${e => { e.stopPropagation(); toggle(); }}
        aria-label=${held ? "Live activity · Display paused" : stateLabel}>
        <span class="mx-live-state" data-online=${online}>
          <i key=${latest?.sequence} class=${latest && !held ? "mx-live-pulse" : ""}></i>
          ${stateLabel}
        </span>
      </button>
      <span id="mx-live-latest" class="mx-live-latest">${latest ? describe(latest) : online ? "Waiting for events" : "Waiting for a connection"}</span>
      <span class="mx-live-tape" aria-hidden="true">
        ${events.slice(0, 24).reverse().map(e => html`<i key=${e.sequence} data-kind=${e.group}></i>`)}
      </span>
      <svg aria-hidden="true" class="mx-live-arrow" width="16" height="16" viewBox="0 0 24 24"
        fill="none" stroke="currentColor" stroke-width="2" focusable="false">
        <polyline points="6 9 12 15 18 9"></polyline>
      </svg>
    </div>
    <div class="mx-live-body" id="mx-live-log" hidden=${!expanded}>
      <div class="mx-row">
        <select aria-label="Filter live activity" value=${filter} onChange=${e => { selectMethod(""); choose(e.currentTarget.value); }}>
          <option value="">All activity</option>
          ${groups.map(group => html`<option value=${group}>${group}</option>`)}
        </select>
        <button disabled=${!online} aria-describedby=${held && pending ? "mx-live-pending" : undefined}
          onClick=${() => hold(held ? null : rows)}>
          ${held ? "Resume display" : "Pause display"}
        </button>
        ${held && pending > 0 && html`<span id="mx-live-pending">
          ${pending} new ${pending === 1 ? "notification" : "notifications"}${pending > 100 ? " · Latest 100 kept" : ""}
        </span>`}
      </div>
      <small>This SAGE · Latest 100 notifications, newest first. Times show local arrival. Gaps are possible. The log clears when you leave or disconnect.</small>
      ${expanded && filter === "Retrieval" && html`<${RetrievalBreakdown} events=${events} method=${method} select=${selectMethod} />`}
      <ol ref=${list} tabindex="0" aria-label="Recent activity">
        ${shown.map(e => html`<li key=${e.sequence} data-kind=${e.group}>
          <time datetime=${e.at.toISOString()}>${e.at.toLocaleTimeString()}</time>
          <b>${e.group}</b><span>${describe(e)}${action(e)}</span>
          ${expanded && e.block && blockDetails(e.block)}
          ${expanded && e.block?.proposals.map(({ id, label }, i) =>
            html`<${ProposalStatus} rosterAction=${rosterAction} key=${id} id=${id} live=${autoCheck} revision=${revisions.get(id)}
              label=${e.block.proposals.length > 1 ? (i + 1) + ". " + label : label} />`)}
          ${expanded && e.block?.more && e.block.proposals.length > 0 &&
            html`<small class="mx-live-block">Only the first eight proposal actions are shown.</small>`}
          ${expanded && e.proposalID && html`<${ProposalStatus} rosterAction=${rosterAction} id=${e.proposalID}
            live=${autoCheck} revision=${revisions.get(e.proposalID)} />`}
        </li>`)}
      </ol>
      ${!shown.length && html`<p>${!online ? "No live connection." : "No matching events yet."}</p>`}
    </div>
  </div>`;
}
