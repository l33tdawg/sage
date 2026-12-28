import { AgentAccess } from "./agent-access.js?v=5";
import { AgentActivity } from "./agent-activity.js?v=1";
import { AgentNetwork, Directory } from "./memory-network.js?v=1";
import { mapConnectome, agentConnections } from "./connectome-map.js";
import { Evidence } from "./memory-evidence.js?v=1";
import { SourceTrail } from "./memory-lineage.js?v=2";

const html = window.html;
const { useState, useRef, useEffect, useLayoutEffect } = preactHooks;
async function read(path, controller) {
  const timeout = setTimeout(() => controller.abort(), 15000);
  try {
    const response = await fetch("/v1/dashboard/" + path, {
      signal: controller.signal,
      cache: "no-store",
    });
    if (!response.ok) throw Error("Unavailable");
    return await response.json();
  } finally {
    clearTimeout(timeout);
  }
}
async function network(controller) {
  const data = await read("network/synapses", controller);
  if (
    !Array.isArray(data.neurons) ||
    !Array.isArray(data.synapses) ||
    data.neurons.some(
      (n) =>
        typeof n.agent_id !== "string" ||
        !n.agent_id.trim() ||
        typeof n.name !== "string",
    ) ||
    new Set(data.neurons.map((n) => n.agent_id)).size !== data.neurons.length ||
    data.synapses.some(
      (e) =>
        !Number.isSafeInteger(e.count) ||
        e.count < 1 ||
        typeof e.from_agent !== "string" ||
        typeof e.to_agent !== "string",
    )
  )
    throw Error("Invalid connections");
  return mapConnectome(data);
}
function useAuthored(agent, versionKey, sse) {
  const [data, set] = useState(null);
  const [version, retry] = useState(0);
  // Switching back before the next author's request finishes must not
  // restore the previous author's cached corroborator identities.
  useLayoutEffect(() => set(null), [agent, versionKey]);
  useEffect(() => {
    if (!agent) return;
    const controller = new AbortController();
    let disposed = false;
    read("memory/engrams?agent=" + encodeURIComponent(agent), controller)
      .then((result) => {
        if (
          result.agent_id !== agent ||
          !Array.isArray(result.engrams) ||
          result.engrams.length > 24 ||
          result.engrams.some(
            (n) =>
              n.status !== "committed" ||
              typeof n.id !== "string" ||
              !n.id ||
              typeof n.content !== "string" ||
              !Array.isArray(n.corroborators ?? []),
          )
        )
          throw Error("Wrong author");
        if (!controller.signal.aborted) set(result);
      })
      .catch(() => {
        if (!disposed) set({ agent_id: agent, failed: true });
      });
    return () => {
      disposed = true;
      controller.abort();
    };
  }, [agent, version, versionKey]);
  useEffect(() => {
    if (!sse || !agent) return;
    let timer;
    function refresh() {
      if (!timer)
        timer = setTimeout(() => {
          timer = null;
          retry((v) => v + 1);
        }, 1800);
    }
    const stop = [
      "remember",
      "forget",
      "reinstate",
      "cocommit",
      "update",
      "connection",
    ].map((name) => sse.on(name, refresh));
    return () => {
      clearTimeout(timer);
      stop.forEach((off) => off());
    };
  }, [sse, agent]);
  return [
    agent && data?.agent_id === agent ? (data.failed ? false : data) : null,
    () => {
      set(null);
      retry(version + 1);
    },
  ];
}
function Authored({
  agent,
  roster,
  scope,
  go,
  trail,
  visit,
  data,
  retry,
  bridge,
}) {
  if (data === null)
    return html`<p role="status">Checking visible memories…</p>`;
  if (!data)
    return html`<p role="alert">Couldn’t load this agent’s memories.</p>
      <button onClick=${retry}>Retry memories</button>`;
  return html`<small
      >Up to 24 committed memories by confidence, independent of map
      filters.${data.projection?.partial || data.continuation_required ? " Partial results." : ""}</small
    >
    ${!data.engrams.length && html`<p>No authored memories returned.</p>`}
    ${data.engrams.map((n) => {
      const peers = [...new Set(n.corroborators)].filter(
        (id) => id !== agent && roster.has(id),
      );
      return html`<article key=${n.id}>
        <small
          >${n.domain} · ${n.memory_type} ·
          ${Number.isFinite(Date.parse(n.created_at)) ? new Date(n.created_at).toLocaleString() : "Time unavailable"}</small
        >
        <p>${n.content}</p>
        ${peers.length > 0 && html`<small>Visible corroborators</small>${peers.map((id) => html`<button title=${id} aria-label=${"Inspect corroborator " + id} onClick=${() => visit(id)}>${roster.get(id).label}</button>`)}`}
        <div class="mx-actions">
          ${peers.length > 0 && html`<button onClick=${() => bridge(n.id)}>Map corroborators</button>`}
          <button data-source-id=${n.id} onClick=${() => trail(n.id)}>
            View source trail
          </button>
          ${scope.get(n.id)?.agent === agent && html`<button onClick=${() => go(n.id)}>Show on map</button>`}
        </div>
      </article>`;
    })} `;
}

function Connections({
  sse,
  records,
  scope,
  initial,
  close,
  select,
  verify,
  resumePath,
  review,
}) {
  const dialog = useRef();
  const picker = useRef();
  const [graph, set] = useState(null);
  const [id, choose] = useState(initial);
  const visibleSelection = useRef();
  const [detail, open] = useState(null);
  const pendingTrail = useRef(resumePath);
  const [returnNotice, notify] = useState("");
  const [version, reload] = useState(0);
  const [copy, status] = useState(null);
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    return () => el.close();
  }, []);
  useEffect(() => {
    let pending,
      timer,
      disposed = false,
      dirty = false;
    async function load() {
      dirty = false;
      const ctrl = new AbortController();
      pending = ctrl;
      try {
        const next = await network(ctrl);
        if (!disposed) set(next);
      } catch {
        if (!disposed) set(false);
      } finally {
        pending = null;
        if (dirty && !disposed) schedule();
      }
    }
    function schedule() {
      if (disposed) return;
      dirty = true;
      if (!pending && !timer)
        timer = setTimeout(() => {
          timer = null;
          load();
        }, 1200);
    }
    const subs = ["connectome", "agent", "connection"].map((type) =>
      sse?.on(type, schedule),
    );
    const offAccess = sse?.on("access", () => {
      // Abort can race a completed response or a queued catch. Retire this
      // request before clearing the view, without waiting for effect cleanup.
      disposed = true;
      clearTimeout(timer);
      timer = null;
      pending?.abort();
      pending = null;
      set(null);
      bridge(null);
      open(null);
      reload((v) => v + 1);
    });
    if (offAccess) subs.push(offAccess);
    load();
    return () => {
      disposed = true;
      pending?.abort();
      clearTimeout(timer);
      subs.forEach((off) => off?.());
    };
  }, [sse, version]);
  const roster = new Map(graph ? graph.nodes.map((n) => [n.agent_id, n]) : []);
  const agent = roster.get(id);
  const rows = agent ? agentConnections(graph, id) : [];
  const [authored, retry] = useAuthored(agent?.agent_id, version, sse);
  // A network review replaces both dialogs. Reopen only after checking
  // the same agent and the authored root, never just a matching label.
  useLayoutEffect(() => {
    const path = pendingTrail.current;
    if (!path || graph === null || (agent && authored === null)) return;
    pendingTrail.current = null;
    const root = path[0].id;
    if (!agent || !authored?.engrams?.some((n) => n.id === root)) {
      notify(
        "Couldn’t reopen the trail. The agent or memory is no longer in the current results.",
      );
      return;
    }
    const source = [
      ...dialog.current.querySelectorAll("[data-source-id]"),
    ].find((button) => button.dataset.sourceId === root);
    source?.focus();
    open({ id: root, resumePath: path });
  }, [graph, agent, authored]);
  // A memory's author may never have been in this roster. Clear missing IDs
  // in either case, but only announce a change for a previously visible agent.
  useLayoutEffect(() => {
    if (agent || !id) visibleSelection.current = id;
    if (!graph || !id || agent) return;
    bridge(null);
    open(null);
    choose("");
    if (!copy?.pending) status(null);
    if (visibleSelection.current !== id) return;
    notify(
      (current) =>
        current || "The selected agent is no longer in the visible roster.",
    );
  }, [graph, id, agent]);
  useLayoutEffect(() => {
    if (returnNotice)
      (picker.current || dialog.current.querySelector("button"))?.focus();
  }, [returnNotice]);
  const [mapped, bridge] = useState(null);
  const record = authored?.engrams?.find((n) => n.id === mapped);
  const memory = record
    ? {
        ...record,
        peers: [...new Set(record.corroborators)].filter(
          (peer) => peer !== id && roster.has(peer),
        ),
      }
    : null;
  useLayoutEffect(() => {
    if (!memory?.peers.length) bridge(null);
  }, [mapped, graph, authored]);
  const max = rows.length ? rows[0].total : 1;
  function visit(next) {
    pendingTrail.current = null;
    notify("");
    bridge(null);
    choose(next);
    if (!copy?.pending) status(null);
    dialog.current.scrollTop = 0;
    picker.current.focus({ preventScroll: true });
  }
  function go(recordID) {
    close();
    select(recordID);
  }
  const valid =
    agent &&
    detail &&
    (detail.participant
      ? detail.participant.agent_id === id
      : detail.pair
        ? rows.some((r) => r.peer_id === detail.pair[1])
        : authored?.engrams?.some((n) => n.id === detail.id));
  useLayoutEffect(() => {
    if (detail && !valid) open(null);
  }, [graph, authored]);
  function agentDetails() {
    return html` ${
        agent &&
        html`<div class="mx-agent-id">
          <b>${agent.label} · ${agent.role}</b><small>${id}</small>
          <button
            disabled=${copy?.pending}
            onClick=${async () => {
              status({ id, pending: true, label: "Copying…" });
              try {
                await navigator.clipboard.writeText(id);
                status({ id, label: "Copied" });
              } catch {
                status({ id, label: "Copy unavailable" });
              }
            }}
          >
            ${copy?.id === id ? copy.label : "Copy ID"}
          </button>
        </div>`
      }
      ${verify && agent && html`<${AgentActivity} key=${id} id=${id} />`}
      ${verify && agent && html`<${AgentAccess} key=${"policy:" + id} id=${id} sse=${sse} />`}
      <${AgentNetwork}
        graph=${graph}
        agent=${agent}
        roster=${roster}
        rows=${rows}
        memory=${memory?.peers.length ? memory : null}
        visit=${visit}
        clear=${() => bridge(null)}
        trail=${(id) => open({ id })}
        paused=${!!detail}
      />
      ${
        !agent
          ? html`<${Directory} graph=${graph} visit=${visit} />`
          : html`<div class="mx-channel-grid">
              <div>
                <h3>Message history</h3>
                <div class="mx-actions">
                  ${["received", "sent"].map((direction) => html`<button onClick=${() => open({ kind: "messages", participant: { agent_id: id, direction } })}>${direction === "sent" ? "Sent messages" : "Received messages"}</button>`)}
                </div>
                <h3>Local peer traffic</h3>
                <small
                  >${agent._outgoing + " sent · " + agent._incoming + " received · " + rows.length + (rows.length === 1 ? " peer" : " peers")}</small
                >
                <small
                  >Peer counts exclude operator notes and remote traffic. Both
                  appear in message history.</small
                >
                ${!rows.length && html`<p>No visible peer traffic returned.</p>`}
                ${rows.map(
                  (r) =>
                    html`<article key=${r.peer_id}>
                      <button class="mx-peer" onClick=${() => visit(r.peer_id)}>
                        ${r.peer_name} →
                      </button>
                      ${r.peer_name !== r.peer_id && html`<small>${r.peer_id}</small>`}
                      <div aria-hidden="true" class="mx-weight">
                        <i style=${{ width: (r.sent / max) * 100 + "%" }}></i
                        ><i
                          style=${{ width: (r.received / max) * 100 + "%" }}
                        ></i>
                      </div>
                      <small
                        >${r.sent + " sent · " + r.received + " received"}</small
                      >
                      ${Number.isFinite(Date.parse(r.last_fired)) && html`<small>Latest · ${new Date(r.last_fired).toLocaleString()}</small>`}
                      <button
                        onClick=${() => open({ kind: "messages", pair: [id, r.peer_id] })}
                      >
                        Search conversation
                      </button>
                    </article>`,
                )}
              </div>
              <div>
                <h3>Authored memories</h3>
                <${Authored}
                  data=${authored}
                  retry=${retry}
                  bridge=${(memoryID) => {
                    bridge(memoryID);
                    dialog.current.scrollTop = 0;
                    requestAnimationFrame(() =>
                      dialog.current
                        ?.querySelector(".mx-network header button")
                        ?.focus(),
                    );
                  }}
                  key=${id}
                  agent=${id}
                  roster=${roster}
                  scope=${scope}
                  go=${go}
                  visit=${visit}
                  trail=${(memory) => open({ id: memory })}
                />
              </div>
            </div>`
      }`;
  }
  function inspector() {
    return html`<dialog
      class="mx-evidence mx-channels"
      aria-label="Agent connections"
      onClickCapture=${() => {
        pendingTrail.current = null;
      }}
      ref=${dialog}
      onClose=${close}
    >
      <div class="mx-row">
        <h2>Agent connections</h2>
        <button onClick=${() => dialog.current.close()}>Close</button>
      </div>
      <p role="status" hidden=${!returnNotice}>${returnNotice}</p>
      ${
        verify &&
        !agent &&
        html`<p class="mx-check-activity">
          Select the exact agent ID to start an activity check. If the agent is
          missing, check <a href="#/network">Agents needing review</a> under
          Agents. You can also inspect <strong>Authored memories</strong> and
          <strong>Sent messages</strong> for earlier activity.
        </p>`
      }
      ${
        graph === null
          ? html`<p role="status">Checking agent connections…</p>`
          : html`
              <div class="mx-actions">
                ${
                  roster.size > 0 &&
                  html`<select
                    ref=${picker}
                    aria-label="Inspect agent"
                    value=${agent ? id : ""}
                    onChange=${(e) => visit(e.target.value)}
                  >
                    <option value="">All visible agents</option>
                    ${[...roster.values()].sort((a, b) => a.label.localeCompare(b.label)).map((a) => html`<option key=${a.agent_id} value=${a.agent_id}>${a.label === a.agent_id ? a.label : a.label + " · " + a.agent_id}</option>`)}
                  </select>`
                }
                <button
                  onClick=${() => {
                    set(null);
                    reload(version + 1);
                  }}
                >
                  ${graph ? "Refresh connections" : "Try again"}
                </button>
              </div>
              ${
                !graph
                  ? html`<p role="alert">
                      Connections unavailable. Check dashboard access and try
                      again.
                    </p>`
                  : !roster.size
                    ? html`<p>No visible agents returned.</p>`
                    : agentDetails()
              }
            `
      }
    </dialog>`;
  }
  return html`${inspector()}
  ${
    valid &&
    (detail.kind === "messages"
      ? html`<${Evidence}
          sse=${sse}
          request=${detail}
          records=${records}
          close=${() => open(null)}
          select=${go}
        />`
      : html`<${SourceTrail}
          sse=${sse}
          record=${detail}
          resumePath=${detail.resumePath}
          review=${review && ((target, path) => review(target, path, id))}
          close=${() => open(null)}
        />`)
  }`;
}

export { Connections };
