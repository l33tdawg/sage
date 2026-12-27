import { Brain } from "./memory-brain.js?v=1";
import { engramNodeID } from "./connectome-map.js";

const html = window.html;
const { useState, useMemo, useLayoutEffect } = preactHooks;
const sent = "#60bbff",
  received = "#4ce5bb",
  author = "#ffd281";

const quiet = "#a7b8c8";
function overview(graph) {
  // Sort by immutable identity so traffic changes do not move points.
  const agents = [...graph.nodes].sort((a, b) =>
    a.agent_id.localeCompare(b.agent_id),
  );
  const count = agents.length;
  const labeled = new Set(
    [...agents]
      .sort((a, b) => b._w - a._w)
      .slice(0, 12)
      .map((n) => n.id),
  );
  const nodes = agents.map((a, i) => {
    const angle = count <= 7 ? (2 * Math.PI * i) / count : i * 2.399963;
    const depth =
      count <= 7 ? 0.3 * Math.sin(angle + 0.7) : 1 - (2 * (i + 0.5)) / count;
    const r = count === 1 ? 0 : Math.sqrt(1 - depth * depth);
    return {
      id: a.id,
      agent: a.agent_id,
      overview: true,
      point: [102 * r * Math.cos(angle), 68 * r * Math.sin(angle), 100 * depth],
      radius: 3 + 4 * Math.sqrt(a._deg),
      color: a._w ? sent : quiet,
      label: labeled.has(a.id) ? a.label : null,
      description: "Inspect agent " + a.agent_id,
      links: [],
    };
  });
  const byID = new Map(nodes.map((n) => [n.id, n]));
  for (const link of graph.links) {
    const src = typeof link.source === "object" ? link.source?.id : link.source;
    const tgt = typeof link.target === "object" ? link.target?.id : link.target;
    if (!src || !tgt || src === tgt || !byID.has(tgt)) continue;
    byID.get(src)?.links.push({
      id: tgt,
      out: true,
      directed: true,
      channel: true,
      color: sent,
      width: 1 + 3 * Math.sqrt(link._w),
    });
  }
  return nodes;
}
function Directory({ graph, visit }) {
  const [search, find] = useState("");
  const [sort, order] = useState("traffic");
  const terms = search.trim().toLowerCase().split(/\s+/);
  const rows = graph.nodes
    .filter((a) => {
      const text = [a.label, a.agent_id, a.role, a.agent_domain]
        .join(" ")
        .toLowerCase();
      return terms.every((t) => text.includes(t));
    })
    .sort((a, b) => {
      if (sort === "traffic" && a._w !== b._w) return b._w - a._w;
      if (sort === "recent") {
        const delta =
          (Date.parse(b._activity) || 0) - (Date.parse(a._activity) || 0);
        if (delta) return delta;
      }
      return (
        a.label.localeCompare(b.label) || a.agent_id.localeCompare(b.agent_id)
      );
    });
  return html`<div class="mx-directory">
    <div class="mx-actions">
      <input
        type="search"
        aria-label="Filter agent list"
        placeholder="Filter by name, ID, role or domain"
        value=${search}
        onInput=${(e) => find(e.target.value)}
      />
      <select
        aria-label="Sort agent list"
        value=${sort}
        onChange=${(e) => order(e.target.value)}
      >
        <option value="traffic">Most traffic</option>
        <option value="recent">Most recent</option>
        <option value="name">Name</option>
      </select>
    </div>
    <small role="status"
      >${rows.length} of ${graph.nodes.length} visible agents · Retained local
      messages</small
    >
    ${rows.map(
      (a) =>
        html`<button
          class="mx-directory-row"
          key=${a.id}
          onClick=${() => visit(a.agent_id)}
        >
          <span
            ><b>${a.label}</b
            >${a.label !== a.agent_id && html`<small>${a.agent_id}</small>`}
            <small
              >${[a.role, a.agent_domain].filter(Boolean).join(" · ")}</small
            ></span
          >
          <span
            >${a._outgoing + " sent · " + a._incoming + " received"}
            <small
              >${Number.isFinite(Date.parse(a._activity)) ? "Latest · " + new Date(a._activity).toLocaleString() : a._w ? "Time unavailable" : "No retained traffic shown"}</small
            ></span
          >
        </button>`,
    )}
  </div>`;
}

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
  graph,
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
    () => (agent ? project(agent, roster, rows, memory) : overview(graph)),
    [agent, roster, rows, memory, graph],
  );
  function select(id) {
    const n = nodes.find((n) => n.id === id);
    if (n?.agent) visit(n.agent);
    else if (nodes.length && id === nodes[0].id) {
      if (memory) trail(memory.id);
      else if (agent) visit(agent.agent_id);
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
      <b
        >${!agent ? "All visible agents" : memory ? "Memory corroboration" : "Message traffic"}</b
      >
      <div>
        ${agent && !memory && html`<button onClick=${() => visit("")}>All agents</button>`}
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
          active=${agent ? nodes[0].id : null}
          select=${select}
          options=${options}
        />
        <div class="mx-map-key">
          ${
            !agent
              ? html`<span
                    ><i style=${{ background: sent }}></i>Retained traffic</span
                  ><span
                    ><i style=${{ background: quiet }}></i>No traffic
                    shown</span
                  >Choose an agent for directions and counts.`
              : html`<span
                    ><i style=${{ background: memory ? author : sent }}></i
                    >${memory ? "Author" : "Sent"}</span
                  >
                  <span
                    ><i style=${{ background: received }}></i
                    >${memory ? "Visible corroborator" : "Received"}</span
                  >
                  ${memory ? "Lines show corroboration, not messages." : "Thicker lines mean more retained messages."}`
          }
        </div>
      </div>`
    }
  </div>`;
}

export { AgentNetwork, Directory };
