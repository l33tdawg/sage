import { Evidence } from "./memory-evidence.js?v=1";
import { SourceTrail } from "./memory-lineage.js?v=1";
import { fetchGraph } from "./api.js?v=1";
import { sampleSurface, mountAtlas } from "./memory-atlas.js?v=1";
const { useEffect, useLayoutEffect, useMemo, useRef, useState } = preactHooks;
const html = window.html;

// The dashboard graph is an authorized, bounded projection, not an event log.
// Domain edges are synthetic layout hints, and must never appear as citations.
const relations = new Map([
  ["supports", ["Supports", "Supported by"]],
  ["contradicts", ["Contradicts", "Contradicted by"]],
  ["causes", ["Causes", "Caused by"]],
  ["precedes", ["Precedes", "Preceded by"]],
  ["refines", ["Refines", "Refined by"]],
  ["related", ["Related to", "Related to"]],
  ["supersedes", ["Supersedes", "Superseded by"]],
  ["duplicates", ["Duplicates", "Duplicated by"]],
  ["parent", ["Parent record · Legacy link", "Child record · Legacy link"]],
]);
function graphSnapshot(payload) {
  if (
    !payload ||
    !Array.isArray(payload.nodes) ||
    !Array.isArray(payload.edges)
  )
    throw Error("Incomplete graph");
  const nodes = new Map();
  for (const n of payload.nodes) {
    if (
      !n ||
      typeof n.id !== "string" ||
      !n.id ||
      nodes.has(n.id) ||
      typeof n.content !== "string" ||
      typeof n.domain !== "string" ||
      typeof n.agent !== "string" ||
      n.status !== "committed"
    )
      throw Error("Invalid record");
    const time = Date.parse(n.created_at);
    nodes.set(n.id, {
      ...n,
      color: "#50ceff",
      point: position(n.id),
      time: Number.isFinite(time) ? time : null,
      links: [],
    });
  }
  for (const { source, target, type } of payload.edges) {
    const a = nodes.get(source),
      b = nodes.get(target),
      labels = relations.get(type);
    if (!a || !b || a === b || !labels) continue;
    a.links.push({ id: target, label: labels[0], out: true });
    b.links.push({ id: source, label: labels[1], out: false });
  }
  const entries = [...nodes.values()].sort(
    (a, b) =>
      (b.time ?? -Infinity) - (a.time ?? -Infinity) || a.id.localeCompare(b.id),
  );
  return {
    entries,
    partial: !!payload.projection?.partial,
    more: !!payload.continuation_required,
    loadedAt: new Date(),
  };
}
const byline = (n) => n.agent_label || n.agent || "Unknown author";
const when = (time) =>
  time == null ? "Time unavailable" : new Date(time).toLocaleString();
function filtered(entries, domain, query) {
  const terms = query.trim().toLowerCase().split(/\s+/);
  return entries.filter((n) => {
    if (domain && n.domain !== domain) return false;
    const text = [
      n.content,
      n.agent_label,
      n.agent,
      n.id,
      n.domain,
      n.memory_type,
      ...(n.tags || []),
    ]
      .join(" ")
      .toLowerCase();
    return terms.every((term) => text.includes(term));
  });
}
// Find connected records *after* filtering, so a hidden node cannot bridge
// two visible records. The direction and kind are preserved in the inspector.
function connected(start, scope) {
  const found = new Set([start]);
  for (const id of found) {
    for (const link of scope.get(id)?.links || [])
      if (scope.has(link.id)) found.add(link.id);
  }
  return found;
}

// Stable positions independent of search order. Only the lines carry meaning.
function position(id) {
  let seed = 2166136261;
  for (const c of id) seed = Math.imul(seed ^ c.charCodeAt(0), 16777619);
  const rand = () => {
    seed ^= seed << 13;
    seed ^= seed >>> 17;
    seed ^= seed << 5;
    return (seed >>> 0) / 4294967296;
  };
  const angle = rand() * 2 * Math.PI,
    r = Math.sqrt(rand());
  return [
    90 * r * Math.cos(angle),
    16 + 62 * r * Math.sin(angle),
    120 * (rand() - 0.5),
  ];
}
let mesh;
async function surface() {
  if (!mesh) {
    const res = await fetch("/ui/assets/brain.obj");
    if (!res.ok) throw Error("Surface unavailable");
    mesh = sampleSurface(await res.text());
  }
  return mesh;
}
function Brain({ records, active, select }) {
  const canvas = useRef(),
    atlas = useRef(),
    callback = useRef();
  callback.current = select;
  const [ready, setReady] = useState(false),
    [failed, setFailed] = useState(false);
  useEffect(() => {
    let live = true;
    surface()
      .then((points) => {
        if (!live) return;
        atlas.current = mountAtlas(canvas.current, points, (id) =>
          callback.current(id),
        );
        setReady(true);
      })
      .catch(() => {
        if (live) setFailed(true);
      });
    return () => {
      live = false;
      atlas.current?.dispose();
    };
  }, []);
  useLayoutEffect(() => {
    if (ready) atlas.current.update(records, active);
  }, [ready, records, active]);
  return html`<div class="mx-map">
    ${
      failed
        ? html`<p>Map unavailable. Choose a record from the list below.</p>`
        : html` <canvas
              tabindex="0"
              ref=${canvas}
              aria-label="Memory map. Drag or use arrow keys to rotate. Select a point or use the record list below."
            ></canvas>
            <span
              >${ready ? "Drag to rotate · Select a point" : "Preparing map…"}</span
            >
            <div>
              <button
                aria-label="Zoom in"
                onClick=${() => atlas.current?.zoomBy(0.2)}
              >
                +
              </button>
              <button
                aria-label="Zoom out"
                onClick=${() => atlas.current?.zoomBy(-0.2)}
              >
                −
              </button>
              <button onClick=${() => atlas.current?.reset()}>
                Reset view
              </button>
            </div>`
    }
  </div>`;
}
function Inspector({ record: n, scope, select, trace, toggle, inspect }) {
  if (!n)
    return html`<aside>
      <h2>No matching memories</h2>
      Change the filters or move forward in time.
    </aside>`;
  const links = n.links.filter((l) => scope.has(l.id));
  return html`<aside aria-label="Memory details">
    <div class="mx-row">
      <h2>Memory details</h2>
      <small>Committed</small>
    </div>
    <p>${n.domain} · ${n.memory_type || "Memory"}</p>
    <small>Record excerpt</small>
    <blockquote>${n.content}</blockquote>
    <dl>
      <dt>Filed by</dt>
      <dd>${byline(n)}${n.agent_label && html`<small>${n.agent}</small>`}</dd>
      <dt>Created</dt>
      <dd>${when(n.time)}</dd>
      ${
        Number.isFinite(n.confidence) &&
        html`<dt>Reported confidence</dt>
          <dd>${Math.round(n.confidence * 100)}%</dd>`
      }
      <dt>Corroborations</dt>
      <dd>${n.corroboration_count ?? "Unknown"}</dd>
      <dt>Memory ID</dt>
      <dd>${n.id}</dd>
    </dl>
    ${
      inspect
        ? html`<div class="mx-actions">
            <button class="mx-primary" onClick=${() => inspect("sources", n)}>
              View source trail
            </button>
            ${n.memory_type?.toLowerCase() === "task" && html`<button onClick=${() => inspect("task", n)}>Task ownership</button>`}
            <button onClick=${() => inspect("messages", n)}>
              Find message references
            </button>
          </div>`
        : html`<p>Choose Latest to inspect sources, tasks and messages.</p>`
    }
    <h3>Recorded links · ${links.length}</h3>
    ${
      links.length
        ? links.map(
            (l) =>
              html`<button class="mx-item" onClick=${() => select(l.id)}>
                <b>${l.label} →</b><span>${scope.get(l.id).content}</span
                ><small>${byline(scope.get(l.id))}</small>
              </button>`,
          )
        : html`<p>No recorded links in this view.</p>`
    }
    ${(trace || links.length > 0) && html`<button class="mx-primary" onClick=${toggle}>${trace ? "Exit thread" : "Follow thread"}</button>`}
  </aside>`;
}

function Workspace({ snapshot, navigate, reload }) {
  const [request, setRequest] = useState(null);
  function inspect(kind, record) {
    setPlay(false);
    setRequest({ kind, record });
  }
  const { entries, loadedAt, partial, more } = snapshot;
  const [query, setQuery] = useState(""),
    [domain, setDomain] = useState(""),
    [chosen, setChosen] = useState(null),
    [anchor, setAnchor] = useState(null);
  const [cut, setCut] = useState(null),
    [play, setPlay] = useState(false);
  const matches = useMemo(
    () => filtered(entries, domain, query),
    [entries, domain, query],
  );
  // A thread is defined by current recorded links. Rewind creation dates
  // within it, including dates before the selected memory was filed.
  const thread = useMemo(() => {
    if (!anchor) return matches;
    const ids = connected(anchor, new Map(matches.map((n) => [n.id, n])));
    return matches.filter((n) => ids.has(n.id));
  }, [matches, anchor]);
  const dates = useMemo(
    () =>
      [
        ...new Set(thread.map((n) => n.time).filter((t) => t != null)),
      ].reverse(),
    [thread],
  );
  const index =
    cut === null ? dates.length - 1 : dates.findLastIndex((t) => t <= cut);
  function seek(i) {
    setCut(i >= dates.length - 1 ? null : dates[i]);
    setPlay(false);
  }
  function clear() {
    setAnchor(null);
    setCut(null);
    setPlay(false);
    setQuery("");
    setDomain("");
  }
  useEffect(() => {
    if (!play) return;
    if (index >= dates.length - 1) {
      setPlay(false);
      return;
    }
    const timer = setTimeout(
      () => setCut(index === dates.length - 2 ? null : dates[index + 1]),
      1200,
    );
    return () => clearTimeout(timer);
  }, [index, dates, play]);
  const scope = useMemo(
    () =>
      new Map(
        thread
          .filter((n) => cut === null || (n.time != null && n.time <= cut))
          .map((n) => [n.id, n]),
      ),
    [thread, cut],
  );
  const records = useMemo(() => {
    if (!anchor) return [...scope.values()];
    return [...scope.values()].reverse();
  }, [anchor, scope]);
  const active =
    records.find((n) => n.id === chosen) ||
    (anchor ? records.at(-1) : records[0]);
  const select = (id) => {
    setPlay(false);
    setChosen(id);
  };
  return html` <div class="mx-row">
      <div>
        <h2>Explore memories</h2>
        <small role="status"
          >${records.length} of ${entries.length} loaded · Committed records
          ${" · Retrieved " + loadedAt.toLocaleTimeString()}${partial || more ? " · Partial results" : ""}</small
        >
      </div>
      <div class="mx-row">
        <button onClick=${reload}>Refresh</button>
        <button disabled=${cut !== null} onClick=${() => inspect("messages")}>
          Search messages
        </button>
        <button onClick=${() => navigate("network?connect=1")}>
          Connect agent
        </button>
        <button
          class="mx-primary"
          onClick=${(e) => e.currentTarget.closest(".memory-explorer").querySelector("dialog").showModal()}
        >
          Quick tour
        </button>
      </div>
    </div>
    <div class="mx-row mx-search">
      <input
        type="search"
        aria-label="Search loaded memories"
        placeholder="Search excerpts, agents, tags or IDs"
        value=${query}
        onInput=${(e) => {
          setAnchor(null);
          setCut(null);
          setPlay(false);
          setQuery(e.target.value);
        }}
      />
      <select
        aria-label="Domain"
        value=${domain}
        onChange=${(e) => {
          setAnchor(null);
          setCut(null);
          setPlay(false);
          setDomain(e.target.value);
        }}
      >
        <option value="">All domains</option>
        ${[...new Set(entries.map((n) => n.domain).filter(Boolean))].sort().map((d) => html`<option value=${d}>${d}</option>`)}
      </select>
      ${(domain || query || anchor || cut !== null) && html`<button onClick=${clear}>Clear filters</button>`}
    </div>
    <div class="mx-layout">
      <section>
        <div class="mx-panel">
          <${Brain} records=${records} active=${active?.id} select=${select} />
          <div class="mx-time">
            <div class="mx-row">
              <b
                >${cut === null ? "All creation dates" : "Created through " + when(cut)}</b
              ><small>Lines show recorded links, not proximity.</small>
            </div>
            <div class="mx-row">
              <button
                disabled=${dates.length < 2}
                onClick=${() => {
                  if (!play) {
                    setChosen(null);
                    if (index === dates.length - 1) setCut(dates[0]);
                  }
                  setPlay(!play);
                }}
              >
                ${play ? "Pause" : "Play"}
              </button>
              <input
                aria-label="Creation time"
                aria-valuetext=${when(dates[index])}
                type="range"
                min="0"
                max=${Math.max(0, dates.length - 1)}
                disabled=${dates.length < 2}
                value=${Math.max(0, index)}
                onInput=${(e) => seek(+e.target.value)}
              />
              <button
                disabled=${cut === null}
                onClick=${() => seek(dates.length - 1)}
              >
                Latest
              </button>
            </div>
            <small
              >Filters by creation time. Links and status reflect the loaded
              snapshot.</small
            >
          </div>
        </div>
        <div class="mx-panel mx-list">
          <h3>
            ${anchor ? "Thread · Oldest first" : "Memories · Newest first"}
          </h3>
          ${
            anchor &&
            html`<p>
                ${"Connected records filed by " + ([...new Set(records.map(byline))].join(", ") || "no visible agents")}
              </p>
              <button onClick=${() => setAnchor(null)}>Exit thread</button>`
          }
          ${!records.length && html`<p>${entries.length ? "No records in view." : "No committed records returned."}</p>`}
          ${records.map((n) => html`<button class="mx-item" key=${n.id} aria-pressed=${n === active} onClick=${() => select(n.id)}><span>${n.content}</span><small>${n.domain} · ${byline(n)} · ${when(n.time)}</small></button>`)}
        </div>
      </section>
      <${Inspector}
        record=${active}
        inspect=${cut === null ? inspect : null}
        scope=${scope}
        select=${select}
        trace=${!!anchor}
        toggle=${() => {
          setPlay(false);
          setChosen(active.id);
          setAnchor(anchor ? null : active.id);
        }}
      />
    </div>
    <${Tour} />
    ${
      request &&
      (request.kind === "sources"
        ? html`<${SourceTrail}
            record=${request.record}
            close=${() => setRequest(null)}
          />`
        : html`<${Evidence}
            request=${request}
            records=${records}
            select=${select}
            close=${() => setRequest(null)}
          />`)
    }`;
}

function Tour() {
  const [i, set] = useState(0);
  const steps = [
    [
      "Choose a memory",
      "Select a point or a record in the list. Drag or use arrow keys to rotate the map. Search covers loaded excerpts and metadata.",
    ],
    [
      "Follow the evidence",
      "Choose View source trail to check the record, signing identities and sources declared when it was filed. Follow thread also includes editable links and older parent records.",
    ],
    [
      "Explore time",
      "Play or scrub to reveal memories by creation date. Latest restores all dates. Clear filters to leave a thread and search all loaded records.",
    ],
    [
      "Connect an agent",
      "Choose Connect agent to open the dashboard setup assistant and review the connection options.",
    ],
  ];
  return html`<dialog aria-labelledby="mx-title" onClose=${() => set(0)}>
    <small>Quick tour · ${i + 1} of ${steps.length}</small>
    <h2 id="mx-title" aria-live="polite">${steps[i][0]}</h2>
    <p>${steps[i][1]}</p>
    <div class="mx-row">
      <button onClick=${(e) => e.target.closest("dialog").close()}>
        Close
      </button>
      ${i > 0 && html`<button onClick=${() => set(i - 1)}>Back</button>`}
      <button
        class="mx-primary"
        onClick=${(e) => (i === steps.length - 1 ? e.target.closest("dialog").close() : set(i + 1))}
      >
        ${i === steps.length - 1 ? "Done" : "Next"}
      </button>
    </div>
  </dialog>`;
}
function MemoryExplorer({ navigate }) {
  const [snapshot, set] = useState(null),
    [version, bump] = useState(0);
  function reload() {
    set(null);
    bump((v) => v + 1);
  }
  useEffect(() => {
    let live = true;
    fetchGraph(250, "committed")
      .then(graphSnapshot)
      .then((result) => {
        if (live) set(result);
      })
      .catch(() => {
        if (live) set(false);
      });
    return () => {
      live = false;
    };
  }, [version]);
  return html`<div class="memory-explorer">
    ${
      snapshot === null
        ? html`<p role="status">Loading committed memories…</p>`
        : snapshot === false
          ? html`<p role="alert">
                Couldn’t load memories. Check your connection and dashboard
                access.
              </p>
              <button onClick=${reload}>Try again</button>`
          : html`<${Workspace}
              snapshot=${snapshot}
              navigate=${navigate}
              reload=${reload}
            />`
    }
  </div>`;
}

export { MemoryExplorer };
