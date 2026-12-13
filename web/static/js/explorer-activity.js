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
const groups = [...new Set(Object.values(kinds).map(([group]) => group))];
const actions = new Map([["propose", "Proposal submitted"], ["vote", "Proposal vote recorded"],
  ["cancel", "Proposal cancelled"], ["domain_reassign", "Domain reassigned"]]);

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
    if (block?.effective) label = "Validator change scheduled for #" + block.effective + " · Block minted";
    label += " · #" + data.height + " · " + data.transactions +
      (data.transactions === 1 ? " transaction" : " transactions");
  }
  if (type === "governance") label = actions.get(data?.action) || name;
  if (group === "Retrieval" && typeof event?.content === "string") {
    const count = /^(\d{1,9}) memories$/.exec(event.content)?.[1];
    if (count) label += " · " + count + (count === "1" ? " result" : " results");
  }
  const key = type === "remember" && typeof event?.memory_id === "string" &&
    event.memory_id.length <= 128 ? event.memory_id : null;
  // Reordering the board has no single task. An ID is a lookup hint only.
  const taskID = type === "task" && typeof event?.memory_id === "string" &&
    /^[A-Za-z0-9_-]{1,128}$/.test(event.memory_id) ? event.memory_id : null;
  return { group, label, key, taskID, sequence, at: new Date(), block, completion: type === "pipeline_complete" };
}

export function ExplorerActivity({ sse, snapshot, inspect, checkRoster, paused }) {
  const [rows, publish] = useState([]);
  const [held, hold] = useState(null);
  const [filter, choose] = useState("");
  const [online, connect] = useState(sse.connected && !document.hidden);
  const summary = useRef();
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
  const shown = events.filter(e => !filter || e.group === filter ||
    (filter === "Governance" && e.block?.effective));
  const records = new Map(snapshot?.entries?.map(n => [n.id, n]));
  const describe = e => {
    const record = records.get(e.key);
    return record ? "Memory committed · " + filingLabel(record) : e.label;
  };
  function action(e) {
    if (expanded && e.block?.effective && checkRoster)
      return html`<button type="button" aria-label=${"Check voting power · #" + e.block.effective}
        onClick=${event => {
          rosterOpener.current = event.currentTarget;
          event.currentTarget.focus({ preventScroll: true });
          checkRoster(e.block.effective);
        }}>Check voting power</button>`;
    const messages = e.group === "Messages";
    if (!expanded || !snapshot || (!messages && !e.taskID && !records.has(e.key))) return null;
    const label = e.taskID ? "View ownership" : messages ? "Search near this time" : "View source trail";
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
    <button type="button" class="mx-live-toggle" ref=${summary}
      aria-expanded=${expanded} aria-controls="mx-live-log" onClick=${toggle} aria-label=${held ? "Live activity · Display paused" : stateLabel}>
      <span class="mx-live-state" data-online=${online}>
        <i key=${latest?.sequence} class=${latest && !held ? "mx-live-pulse" : ""}></i>
        ${stateLabel}
      </span>
      <span class="mx-live-latest">${latest ? describe(latest) : online ? "Waiting for events" : "Waiting for a connection"}</span>
      <span class="mx-live-tape" aria-hidden="true">
        ${events.slice(0, 24).reverse().map(e => html`<i key=${e.sequence} data-kind=${e.group}></i>`)}
      </span>
      <span aria-hidden="true" class="mx-live-arrow">⌄</span>
    </button>
    <div class="mx-live-body" id="mx-live-log" hidden=${!expanded}>
      <div class="mx-row">
        <select aria-label="Filter live activity" value=${filter} onChange=${e => choose(e.currentTarget.value)}>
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
      <ol tabindex="0" aria-label="Recent activity">
        ${shown.map(e => html`<li key=${e.sequence} data-kind=${e.group}>
          <time datetime=${e.at.toISOString()}>${e.at.toLocaleTimeString()}</time>
          <b>${e.group}</b><span>${describe(e)}${action(e)}</span>
          ${expanded && e.block && blockDetails(e.block)}
        </li>`)}
      </ol>
      ${!shown.length && html`<p>${!online ? "No live connection." : "No matching events yet."}</p>`}
    </div>
  </div>`;
}
