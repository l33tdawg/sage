import { Brain } from "./memory-brain.js?v=1";
import { engramNodeID } from "./connectome-map.js";

const html = window.html;
const { useState, useMemo, useLayoutEffect } = preactHooks;
const sent = "#60bbff",
  received = "#4ce5bb",
  author = "#ffd281";
function project(agent, roster, rows, memory) {
  const hub = memory ? engramNodeID(memory.id) : agent.id;
  const nodes = [
    {
      id: hub,
      label: memory ? "Memory" : agent.label,
      description: memory
        ? "Inspect mapped memory source trail"
        : "Selected agent " + agent.agent_id,
      color: memory ? author : "#ffffff",
      point: [0, 0, 0],
      links: [],
    },
  ];
  const links = nodes[0].links;
  const peers = memory
    ? [agent.agent_id, ...memory.peers]
    : rows.map((r) => r.peer_id);
  const max = rows[0]?.total || 1;
  if (memory) {
    for (const id of peers)
      links.push({
        id: roster.get(id).id,
        color: id === agent.agent_id ? author : received,
        directed: false,
      });
  } else {
    for (const r of rows) {
      for (const out of [true, false]) {
        const count = out ? r.sent : r.received;
        if (count)
          links.push({
            id: r.peer_node_id,
            color: out ? sent : received,
            channel: true,
            directed: true,
            out,
            width: 1 + 3 * Math.sqrt(count / max),
          });
      }
    }
  }
  // A shallow inner orbit keeps the busiest peers legible. Distribute the
  // rest over successive depths; the picker retains every visible identity.
  const total = Math.min(peers.length, 6);
  peers.forEach((id, i) => {
    const peer = roster.get(id);
    const angle = i < total ? (2 * Math.PI * i) / total : i * 2.399963;
    const depth =
      i < total
        ? 35 * Math.cos(angle + 0.4)
        : 100 * ((2 * (i - total + 0.5)) / (peers.length - total) - 1);
    const r = i < total ? 1 : 0.82 * Math.sqrt(1 - (depth / 110) ** 2);
    nodes.push({
      id: peer.id,
      label: i < total ? peer.label : null,
      description: "Inspect agent " + id,
      agent: id,
      color: memory ? (i === 0 ? author : received) : "#a4dfff",
      point: [106 * r * Math.cos(angle), 66 * r * Math.sin(angle), depth],
      links: [],
    });
  });
  return nodes;
}
function AgentNetwork({
  agent,
  roster,
  rows,
  memory,
  visit,
  trail,
  clear,
  paused,
}) {
  const [spin, rotate] = useState(false);
  const [visible, show] = useState(true);
  const motion = useMemo(
    () => matchMedia("(prefers-reduced-motion: reduce)"),
    [],
  );
  const [reduced, reduce] = useState(motion.matches);
  useLayoutEffect(() => {
    function sync() {
      reduce(motion.matches);
      if (motion.matches) rotate(false);
    }
    motion.addEventListener("change", sync);
    return () => motion.removeEventListener("change", sync);
  }, [motion]);
  useLayoutEffect(() => {
    if (memory) show(true);
  }, [memory?.id]);
  const nodes = useMemo(
    () => project(agent, roster, rows, memory),
    [agent, roster, rows, memory],
  );
  function select(id) {
    const n = nodes.find((n) => n.id === id);
    if (n?.agent) visit(n.agent);
    else if (id === nodes[0].id) {
      if (memory) trail(memory.id);
      else visit(agent.agent_id);
    }
  }
  const options = useMemo(
    () => ({
      opacity: 38,
      spin: spin && !paused && !reduced,
      flow: paused || reduced ? "off" : "once",
    }),
    [spin, paused, reduced],
  );
  return html`<div class="mx-network">
    <header>
      <b>${memory ? "Memory corroboration" : "Message traffic"}</b>
      <div>
        ${memory && html`<button onClick=${clear}>Back to traffic</button>`}
        ${visible && !reduced && html`<button onClick=${() => rotate(!spin)}>${spin ? "Pause rotation" : "Auto-rotate"}</button>`}
        <button
          aria-expanded=${visible}
          onClick=${() => {
            rotate(false);
            show(!visible);
          }}
        >
          ${visible ? "Hide 3D" : "Show 3D"}
        </button>
      </div>
    </header>
    ${memory && html`<p>${memory.content}</p>`}
    ${
      visible &&
      html`<div
        onFocusIn=${() => rotate(false)}
        onPointerDown=${() => rotate(false)}
        onKeyDown=${(e) => {
          if (e.key.startsWith("Arrow")) rotate(false);
        }}
      >
        <${Brain}
          network=${true}
          records=${nodes}
          active=${nodes[0].id}
          select=${select}
          options=${options}
        />
        <div class="mx-map-key">
          <span
            ><i style=${{ background: memory ? author : sent }}></i
            >${memory ? "Author" : "Sent"}</span
          >
          <span
            ><i style=${{ background: received }}></i
            >${memory ? "Visible corroborator" : "Received"}</span
          >
          ${memory ? "Lines show corroboration, not messages." : "Thicker lines mean more retained messages."}
        </div>
      </div>`
    }
  </div>`;
}

export { AgentNetwork };
