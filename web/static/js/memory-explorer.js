import { ExplorerActivity } from "./explorer-activity.js?v=1";
import { useHistoricalRepair } from "./historical-repair.js?v=1";
import { Activity, hourOf } from "./memory-activity.js?v=1";
import { Connections } from "./memory-connections.js?v=9";
import { byline, compactFilingLabel, filingLabel, linksFrom, shortAuthorID, ThreadRail, ThreadPath, useThreadNames, when } from "./memory-thread.js?v=2";
import { DomainBrowser, domainIndex } from "./memory-domains.js?v=4";
import { ExplorerTour } from "./memory-tour.js?v=4";
import { Evidence } from "./memory-evidence.js?v=1";
import { CreateTask } from "./create-task.js?v=1";
import { TaskBoard } from "./task-board.js?v=1";
import { SourceTrail, readSource } from "./memory-lineage.js?v=3";
import { AuditTrail } from "./memory-audit.js?v=2";
import { MemoryTags } from "./memory-tags.js?v=2";
import { ForgetReview, useForget } from "./memory-forget.js?v=1";
import { fetchGraph } from "./api.js?v=1";
import {
  useMapDisplay,
  PanelDivider,
  swatch,
  backingLabel,
  recordAge,
  signalLabel,
  confidenceLabel,
} from "./map-display.js?v=1";
import { MemoryMap } from "./memory-map.js?v=1";
const { useRef, useLayoutEffect, useEffect, useMemo, useState } = preactHooks;
const html = window.html;

// The dashboard graph is an authorized, bounded projection, not an event log.
// Domain edges are synthetic layout hints, and must never appear as citations.
const relations = new Map([
  ["supports", ["Supports", "Supported by", "#5ee2a0"]],
  ["contradicts", ["Contradicts", "Contradicted by", "#ff7582"]],
  ["causes", ["Causes", "Caused by", "#5ab0ff"]],
  ["precedes", ["Precedes", "Preceded by", "#ffd166"]],
  ["refines", ["Refines", "Refined by", "#c0a3ff"]],
  ["related", ["Related to", "Related to", "#9bb4ce"]],
  ["supersedes", ["Supersedes", "Superseded by", "#ff8a3d"]],
  ["duplicates", ["Duplicates", "Duplicated by", "#c1cadd"]],
  [
    "parent",
    ["Parent record · Legacy link", "Child record · Legacy link", "#85b4cd"],
  ],
]);
function graphSnapshot(payload, drill) {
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
      (drill && n.domain !== drill) ||
      typeof n.agent !== "string" ||
      (n.agent_label != null && typeof n.agent_label !== "string") ||
      (n.agent_is_root != null && typeof n.agent_is_root !== "boolean") ||
      (n.memory_type != null && typeof n.memory_type !== "string") ||
      (n.tags != null && (!Array.isArray(n.tags) ||
        !n.tags.every(tag => typeof tag === "string"))) ||
      n.status !== "committed"
    )
      throw Error("Invalid record");
    const time = Date.parse(n.created_at);
    nodes.set(n.id, {
      ...n,
      confidence:
        Number.isFinite(n.confidence) && n.confidence >= 0 && n.confidence <= 1
          ? n.confidence
          : null,
      corroboration_count:
        Number.isSafeInteger(n.corroboration_count) &&
        n.corroboration_count >= 0
          ? n.corroboration_count
          : null,
      color: "#50ceff",
      point: position(n.id),
      intensity: 1,
      marker: null,
      radius: undefined,
      time: Number.isFinite(time) ? time : null,
      links: [],
    });
  }
  for (const { source, target, type } of payload.edges) {
    const a = nodes.get(source),
      b = nodes.get(target),
      labels = relations.get(type);
    if (!a || !b || a === b || !labels) continue;
    const style = {
      type,
      color: labels[2],
      directed:
        type !== "related" && type !== "duplicates" && type !== "contradicts",
    };
    a.links.push({ ...style, id: target, label: labels[0], out: true });
    b.links.push({ ...style, id: source, label: labels[1], out: false });
  }
  const entries = [...nodes.values()].sort(
    (a, b) =>
      (b.time ?? -Infinity) - (a.time ?? -Infinity) || a.id.localeCompare(b.id),
  );
  return {
    entries,
    domains: domainIndex(payload, entries),
    partial: !!payload.projection?.partial,
    stale:
      payload.stale_cache === true || payload.projection?.refreshing === true,
    more: !!payload.continuation_required,
    loadedAt: new Date(),
  };
}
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
const symbols = {
  earlier: "M6 5v14 M18 5l-9 7 9 7z",
  later: "M18 5v14 M6 5l9 7-9 7z",
  refresh: "M20 11a8 8 0 1 0-2 6M20 4v7h-7",
  tour: "M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0 M16 8l-3 6-5 2 3-6z",
  messages: "M5 4h14q2 0 2 2v10q0 2-2 2H9l-6 4V6q0-2 2-2z M8 9h8 M8 13h5",
  tasks: "M4 4h16v16H4z M8 12l3 3 5-6",
  add: "M5 12h14M12 5v14",
  networks: "M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0 M2 12h20 M12 2q-9 10 0 20 M12 2q9 10 0 20",
  agents:
    "M14 8a4 4 0 1 1-8 0 4 4 0 1 1 8 0 M3 20v-1a7 5 0 0 1 14 0v1 M17 5q6 3 0 6 M18 14q4 1 4 6",
  sources: "M4 3h12l4 4v14H4z M14 3v6h6 M8 12h8 M8 16h6",
  audit: "M5 4h14v16H5z M8 8h8 M8 12h8 M8 16h5 M2 8h3 M2 12h3 M2 16h3",
  thread:
    "M6 7v10 M6 13q12 0 12-6 M9 4a3 3 0 1 1-6 0 3 3 0 1 1 6 0 M9 20a3 3 0 1 1-6 0 3 3 0 1 1 6 0 M21 4a3 3 0 1 1-6 0 3 3 0 1 1 6 0",
};
function icon(name) {
  return html`<svg
    aria-hidden="true"
    width="16"
    height="16"
    viewBox="0 0 24 24"
    fill="none"
    stroke="currentColor"
    stroke-width="1.8"
    stroke-linecap="round"
    stroke-linejoin="round"
  >
    <path d=${symbols[name]} />
  </svg>`;
}
function jump(ref) {
  ref.current?.focus({ preventScroll: true });
  ref.current?.scrollIntoView({ block: "start" });
}

// A selection can remove its own trigger. If the user already moved to a
// different control, leave both focus and the scroll position there.
function afterSelection(focus) {
  const origin = document.activeElement;
  requestAnimationFrame(() => {
    if (document.hidden) return;
    const active = document.activeElement;
    if (active === origin || (!origin?.isConnected && active === document.body))
      focus();
  });
}

// Move focus independently of selection. Enter and Space retain native
// button activation; modifiers and keys in other controls keep their defaults.
function browseRows(event) {
  if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
  const row = event.target.closest("button.mx-item");
  if (!row) return;
  let next;
  switch (event.key) {
    case "ArrowDown":
      next = row.nextElementSibling;
      break;
    case "ArrowUp":
      next = row.previousElementSibling;
      break;
    case "Home":
      next = event.currentTarget.querySelector("button.mx-item");
      break;
    case "End":
      next = event.currentTarget.lastElementChild;
      break;
    default:
      return;
  }
  event.preventDefault();
  if (next?.matches("button.mx-item")) next.focus();
}

function Inspector({
  disputes,
  loadedAt,
  colors,
  inspector,
  map,
  list,
  forget,
  record: n,
  names,
  utc,
  scope,
  select,
  start,
  toggle,
  inspect,
  empty,
}) {
  if (empty)
    return html`<aside>
      <h2>No committed memories loaded</h2>
      Use Refresh to check again, or Connect agent to set up a contributor.
    </aside>`;
  if (!n)
    return html`<aside>
      <h2>No matching memories</h2>
      Change the filters or move forward in time.
    </aside>`;
  const links = n.links.filter((l) => scope.has(l.id));
  const [copiedField, setCopiedField] = useState("");
  function copyValue(field, value) {
    if (!value) return;
    navigator.clipboard?.writeText(value).then(() => {
      setCopiedField(field);
      setTimeout(() => setCopiedField(cur => cur === field ? "" : cur), 1600);
    }).catch(() => {});
  }
  const authorLabel = byline(n, names);
  const authorIsRawID = !n.agent_label && authorLabel === n.agent;
  return html`<aside aria-label="Memory details" tabindex="-1" ref=${inspector}>
    <div class="mx-row mx-inspector-head">
      <h2>Memory details</h2>
      <small class="mx-committed">Committed</small>
    </div>
    <div class="mx-detail-jumps">
      <button class="mx-jump" onClick=${() => jump(map)}>Back to map</button>
      <button
        class="mx-jump"
        onClick=${() => {
          const row = list.current?.querySelector('[aria-pressed="true"]');
          row?.focus({ preventScroll: true });
          row?.scrollIntoView({ block: "center" });
        }}
      >
        Show in list
      </button>
    </div>
    <p class="mx-inspector-meta">
      ${colors && swatch(n.domain)}${n.domain || "No domain"} ·
      ${n.memory_type || "Memory"}
    </p>
    <blockquote>${n.content}</blockquote>
    ${start && html`<${ThreadPath}
      names=${names}
      start=${start}
      record=${n}
      scope=${scope}
      utc=${utc}
      inspect=${inspect}
      select=${(id) => {
        select(id);
        afterSelection(() => jump(inspector));
      }}
    />`}
    <dl data-tour="author">
      <dt>Filed by</dt>
      <dd class="mx-id-dd">
        ${authorIsRawID
          ? html`<span class="mx-id-chip" title=${n.agent}>${shortAuthorID(n.agent)}</span>`
          : html`<span>${authorLabel}</span>${n.agent && authorLabel !== n.agent && html`<small class="mx-id-chip" title=${n.agent}>${n.agent}</small>`}`}
        ${n.agent && html`<button type="button" class="mx-copy-btn" aria-label="Copy author ID" title="Copy full author ID" onClick=${() => copyValue("agent", n.agent)}>${copiedField === "agent" ? "Copied" : "Copy"}</button>`}
      </dd>
      <dt>Created</dt>
      <dd>${when(n.time, utc)}</dd>
      <dt>Confidence</dt>
      <dd>${confidenceLabel(n)}</dd>
      <dt>Corroborations</dt>
      <dd>${backingLabel(n)}</dd>
      <dt>Memory ID</dt>
      <dd class="mx-id-dd">
        <span class="mx-id-chip" title=${n.id}>${n.id}</span>
        <button type="button" class="mx-copy-btn" aria-label="Copy memory ID" title="Copy full memory ID" onClick=${() => copyValue("id", n.id)}>${copiedField === "id" ? "Copied" : "Copy"}</button>
      </dd>
    </dl>
    <details class="mx-signals">
      <summary>How to read these signals</summary>
      <p>
        <b>Age at retrieval: ${recordAge(n.time, loadedAt)}.</b> Confidence is
        the author’s estimate when filing. The map does not show a score
        adjusted for age.
      </p>
      <p>
        Corroborations count distinct agents that backed this memory. Multiple
        entries from one agent count once. Some identities may be hidden.
      </p>
      <p>
        Committed means the ledger accepted the record. It does not prove the
        claim. This map only includes committed records and shows their status
        at retrieval, even during playback.
      </p>
      ${inspect && html`<p>Open the source trail to check for challenged sources.</p>`}
      ${inspect && disputes && html`<button onClick=${disputes}>Find challenged memories</button>`}
    </details>
    ${
      inspect
        ? html`<div
            class="mx-investigate"
            role="group"
            aria-label="Inspect evidence"
          >
            <button data-tour="audit" onClick=${() => inspect("audit", n)}>
              ${icon("audit")}Trace audit trail
            </button>
            <button data-tour="sources" onClick=${() => inspect("sources", n)}>
              ${icon("sources")}View source trail
            </button>
            ${n.memory_type?.toLowerCase() === "task" && html`<button data-tour="ownership" onClick=${() => inspect("task", n)}>${icon("tasks")}Task ownership</button>`}
            <button
              data-tour="mentions"
              onClick=${() => inspect("messages", n)}
            >
              ${icon("messages")}Find message references
            </button>
          </div>`
        : html`<p>Choose Latest to inspect sources, tasks and messages.</p>`
    }
    ${!start && links.length > 0 && html`<button data-tour="thread" class="mx-follow" onClick=${toggle}>${icon("thread")}Follow thread</button>`}
    ${
      inspect &&
      html`<div class="mx-manage" role="group" aria-label="Manage memory">
        <button onClick=${() => inspect("tags", n)}>Edit tags</button>
        ${forget.previous(n.id) ? html`<small>Forget request · ${forget.previous(n.id)}</small>` : html`<button disabled=${forget.sending} onClick=${() => inspect("forget", n)}>Review forget request</button>`}
      </div>`
    }
    ${
      links.length
        ? html`<h3>Recorded links · ${links.length}</h3>
          ${links.map(
            (l) =>
              html`<button class="mx-item" onClick=${() => select(l.id)}>
                <b>${l.label} →</b><span>${scope.get(l.id).content}</span
                ><small>${compactFilingLabel(scope.get(l.id), names)}</small>
              </button>`,
          )}`
        : html`<p class="mx-links-empty">Recorded links · 0</p>`
    }
  </aside>`;
}

// Compare only fresh projections in the same mounted workspace. A cached
// subset can omit authorized records, so it must not replace the baseline.
// Keep IDs only, never previous excerpts, and never infer creation from a diff.
function useArrivals(snapshot, scope, latest) {
  const previous = useRef();
  const [batch, setBatch] = useState(null);
  useLayoutEffect(() => {
    if (snapshot.stale || snapshot.partial) {
      setBatch(null);
      if (snapshot.partial) previous.current = null;
      return;
    }
    const prior = previous.current;
    previous.current = new Set(snapshot.entries.map((n) => n.id));
    if (!prior || !latest) return;
    const ids = new Set([...scope.keys()].filter((id) => !prior.has(id)));
    if (ids.size) setBatch({ ids, start: performance.now() });
  }, [snapshot]);
  // Dropping a filter or returning to Latest must not replay a cue.
  useLayoutEffect(() => {
    setBatch((current) => {
      if (!latest || !current) return null;
      const ids = new Set([...current.ids].filter((id) => scope.has(id)));
      if (ids.size === current.ids.size) return current;
      return ids.size ? { ...current, ids } : null;
    });
  }, [scope, latest]);
  return [batch, () => setBatch(null)];
}

function Workspace({
  activityInspect,
  display,
  drill,
  navigate,
  view,
  saved,
  setupButton,
  setupOpen,
  paused,
  forget,
  sse,
  busy,
  connection,
  snapshot,
  connect,
  reload,
  library,
  initial,
}) {
  const [tour, setTour] = useState(null);
  const [request, setRequest] = useState(null);
  const liveInspection = useRef(0);
  function inspect(kind, record) {
    setPlay(false);
    setRequest({ kind, record });
  }
  useLayoutEffect(() => {
    // Live activity describes the present, even when the map is rewound.
    activityInspect.current = ({ id, activity, taskID }, returnFocus) => {
      if (taskID || activity) {
        setPlay(false);
        // Reopening the same row can beat the prior dialog’s queued close.
        setRequest({ kind: taskID ? "task" : "messages", taskID, activity,
          inspection: ++liveInspection.current, returnFocus });
        return;
      }
      const record = snapshot.entries.find(n => n.id === id);
      if (!record && !id) return;
      setPlay(false);
      // Keep off-map lookups separate from graph records. SourceTrail
      // checks the requested ID directly and pins the first verified hash.
      setRequest({ kind: "sources", record, lookupID: record ? undefined : id,
        inspection: ++liveInspection.current, fromActivity: true, returnFocus });
    };
    return () => { activityInspect.current = null; };
  }, [snapshot]);
  const activityFocus = useRef(null);
  useLayoutEffect(() => {
    // Native close restores focus before its queued close event. Do not
    // pull it back from a different row the user has already moved to.
    if (!request && document.activeElement === document.body) activityFocus.current?.();
    activityFocus.current = request?.returnFocus;
  }, [request]);
  function reviewSharing(target, resumePath, agent) {
    setupButton.current = request.kind === "verify" ? "connect" : request.kind;
    setRequest({ ...request, resumePath, agent });
    connect(null, "federation", target);
  }
  const { entries, loadedAt, partial, more } = snapshot;
  const domainButton = useRef();
  const libraryButton = useRef();
  useLayoutEffect(() => {
    if (view?.fromLibrary) libraryButton.current?.focus();
    else if (view) domainButton.current?.focus();
  }, []);
  function openLibrary(status) {
    library({
      query,
      domain: drill || domain,
      id: active?.id,
      status,
      mapRoute: {
        drill,
        saved,
        view: {
          query,
          domain,
          hours,
          cut,
          anchor,
          id: active?.id,
          fromLibrary: true,
        },
      },
    });
  }
  const origin = view || initial;
  const [query, setQuery] = useState(origin?.query || ""),
    [domain, setDomain] = useState(origin?.domain || ""),
    [chosen, setChosen] = useState(origin?.id || null),
    [anchor, setAnchor] = useState(view?.anchor || null);
  const [hours, setHours] = useState(() => view?.hours || new Set());
  const utc = hours.size > 0;
  const [cut, setCut] = useState(view?.cut ?? null),
    [play, setPlay] = useState(false);
  const [speed, setSpeed] = useState(1);
  const [timeOpen, setTimeOpen] = useState(() => view?.cut != null || (view?.hours?.size || 0) > 0);
  const [livePulse, setLivePulse] = useState(null);
  useEffect(() => {
    if (!sse || typeof sse.on !== "function") return;
    const events = [
      "block",
      "remember",
      "recall",
      "search",
      "hybrid",
      "cocommit",
      "reinstate",
      "task",
      "import",
      "consensus",
      "pipeline_send",
      "pipeline_complete",
      "connectome",
      "agent",
    ];
    const unsubs = events.map((kind) =>
      sse.on(kind, (payload) => {
        if (document.hidden) return;
        setLivePulse({
          kind,
          id: payload?.memory_id || payload?.id || "",
          domain: payload?.domain || "",
          start: performance.now(),
        });
      }),
    );
    return () => unsubs.forEach((u) => u?.());
  }, [sse]);
  useEffect(() => {
    if (cut !== null || hours.size > 0 || play) setTimeOpen(true);
  }, [cut, hours, play]);
  const matches = useMemo(
    () => filtered(entries, domain, query),
    [entries, domain, query],
  );
  // A thread is defined by current recorded links. Rewind creation dates
  // within it, including dates before the selected memory was filed.
  const connectedRecords = useMemo(() => {
    if (!anchor) return matches;
    const ids = linksFrom(anchor.id, new Map(matches.map((n) => [n.id, n])));
    return matches.filter((n) => ids.has(n.id));
  }, [matches, anchor]);
  const names = useThreadNames(anchor, connectedRecords, sse);
  const thread = useMemo(
    () =>
      hours.size
        ? connectedRecords.filter((n) => hours.has(hourOf(n.time)))
        : connectedRecords,
    [connectedRecords, hours],
  );
  function chooseHours(next) {
    setPlay(false);
    setCut(null);
    setHours(next);
    setChosen(active?.id);
  }
  const dates = useMemo(
    () =>
      [
        ...new Set(thread.map((n) => n.time).filter((t) => t != null)),
      ].reverse(),
    [thread],
  );
  const index =
    cut === null ? dates.length - 1 : dates.findLastIndex((t) => t <= cut);
  function exitThread() {
    setPlay(false);
    setCut(anchor.cut);
    setHours(anchor.hours);
    setChosen(anchor.id);
    setAnchor(null);
    afterSelection(() =>
      document.querySelector('.memory-explorer [data-tour="thread"]')?.focus(),
    );
  }
  function seek(i) {
    if (anchor) setChosen(null);
    setCut(i >= dates.length - 1 ? null : dates[i]);
    setPlay(false);
  }
  function step(delta) {
    const next = index + delta;
    if (next < 0 || next >= dates.length) return;
    setChosen(null);
    seek(next);
  }
  function clear() {
    setHours(new Set());
    setAnchor(null);
    setCut(null);
    setPlay(false);
    setQuery("");
    setDomain("");
  }
  useEffect(() => {
    if (!play) return;
    function hide() {
      if (document.hidden) setPlay(false);
    }
    hide();
    document.addEventListener("visibilitychange", hide);
    return () => document.removeEventListener("visibilitychange", hide);
  }, [play]);
  useEffect(() => {
    if (!play || tour || paused || document.hidden) return;
    if (index >= dates.length - 1) {
      setPlay(false);
      return;
    }
    const timer = setTimeout(
      () => {
        if (!document.hidden)
          setCut(index === dates.length - 2 ? null : dates[index + 1]);
      },
      1200 / speed,
    );
    return () => clearTimeout(timer);
  }, [index, dates, play, tour, paused, speed]);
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
  const previous = useRef(snapshot);
  const lastFocus = useRef();
  const latest = cut === null && !play;
  const [batch, dismiss] = useArrivals(snapshot, scope, latest);
  const arrivals =
    batch && latest && !snapshot.stale && !partial
      ? records.filter((n) => batch.ids.has(n.id))
      : [];
  const nextArrival =
    arrivals[
      (arrivals.findIndex((n) => n.id === chosen) + 1) %
        Math.max(1, arrivals.length)
    ];
  // Keep even the initially displayed memory in place on a live refresh.
  // Timeline playback must still follow the current cutoff.
  const retained =
    previous.current !== snapshot && latest
      ? scope.get(lastFocus.current)
      : null;
  const active =
    retained || scope.get(chosen) || (anchor ? records.at(-1) : records[0]);
  // Preserve an explicit selection on updates. If a focused thread drops
  // out of the bounded graph, don't silently widen to unrelated records.
  const missingStart = anchor && !matches.some((n) => n.id === anchor.id);
  const inspector = useRef(),
    list = useRef(),
    map = useRef();
  useLayoutEffect(() => {
    const panel = inspector.current;
    if (panel && !panel.contains(document.activeElement)) panel.scrollTop = 0;
  }, [active?.id]);
  useLayoutEffect(() => {
    lastFocus.current = active?.id;
  }, [active]);
  useLayoutEffect(() => {
    if (previous.current === snapshot) return;
    previous.current = snapshot;
    if (retained) setChosen(retained.id);
    if (request?.record) {
      const next = request.fromActivity
        ? snapshot.entries.find(n => n.id === request.record.id)
        : scope.get(request.record.id);
      if (!next || JSON.stringify(next) !== JSON.stringify(request.record))
        setRequest(null);
    }
    if (missingStart) setPlay(false);
    // Keep empty hours selected: dropping the final hour would silently
    // switch the investigator to all dates when a record leaves the window.
    if (hours.size && !thread.length) setPlay(false);
  }, [snapshot]);
  const select = (id) => {
    setPlay(false);
    setChosen(id);
  };
  function selectRow(id) {
    select(id);
    // On stacked layouts the inspector precedes the list and may be
    // hundreds of rows away. Keep map and link selection in place.
    const stacked = matchMedia("(max-width: 940px)");
    if (stacked.matches) afterSelection(() => {
      if (stacked.matches) jump(inspector);
    });
  }
  const domains = [
    ...new Set([...entries.map((n) => n.domain), domain].filter(Boolean)),
  ].sort();
  return html`<div class="mx-workspace-head">
      <div class="mx-title">
        <h2>Explore memories</h2>
        <button
          class="mx-guide"
          onClick=${(e) => {
            e.currentTarget.focus({ preventScroll: true });
            setTour("quick");
          }}
        >
          ${icon("tour")}Quick tour
        </button>
        <button data-tour="refresh" disabled=${busy} onClick=${reload}>
          ${icon("refresh")}Refresh
        </button>
      </div>
      <div class="mx-tools">
        <div role="group" aria-label="Message tools">
          <button
            data-tour="messages"
            disabled=${cut !== null}
            onClick=${() => inspect("messages")}
          >
            ${icon("messages")}Search messages
          </button>
        </div>
        <div role="group" aria-label="Task tools">
          <button
            disabled=${cut !== null}
            onClick=${() => {
              if (active) setChosen(active.id);
              inspect("board");
            }}
          >
            ${icon("tasks")}Task board
          </button>
          <button
            data-tour="create-task"
            disabled=${cut !== null}
            onClick=${() => {
              if (active) setChosen(active.id);
              inspect("create-task");
            }}
          >
            ${icon("add")}New task
          </button>
        </div>
        <div role="group" aria-label="Agent tools">
          <button
            disabled=${cut !== null}
            data-tour="connections"
            onClick=${() => inspect("connections")}
          >
            ${icon("agents")}Agent connections
          </button>
          <button
            data-tour="networks"
            data-tooltip="Connect an independent network, choose which agents it can find and review memory sharing in both directions."
            onClick=${(event) => {
              setPlay(false);
              event.currentTarget.focus({ preventScroll: true });
              setupButton.current = "networks";
              connect(null, "federation");
            }}
          >
            ${icon("networks")}Federated networks
          </button>
          <button
            data-tour="connect"
            onClick=${(event) => {
              setPlay(false);
              event.currentTarget.focus({ preventScroll: true });
              setupButton.current = "connect";
              connect(cut === null ? () => inspect("verify") : null);
            }}
          >
            ${icon("add")}Connect agent
          </button>
        </div>
      </div>
      <small data-tour="scope" role="status"
        >${records.length} of ${entries.length} loaded · Committed records
        ${" · Retrieved " + loadedAt.toLocaleTimeString()}${partial || more ? " · Partial results" : ""}${snapshot.stale ? " · Cached map" : ""}${busy ? " · Updating…" : connection === null ? "" : connection ? " · Live updates on" : " · Live updates disconnected"}</small
      >
    </div>
    <div class="mx-row mx-search">
      <input
        type="search"
        data-tour="search"
        aria-label="Search loaded memories"
        placeholder="Search excerpts, agents, tags or IDs"
        value=${query}
        onInput=${(e) => {
          setAnchor(null);
          setHours(new Set());
          setCut(null);
          setPlay(false);
          setQuery(e.target.value);
        }}
      />
      ${
        drill
          ? html`<button ref=${domainButton} onClick=${() => navigate("", {})}>
              ← Back to overview
            </button>`
          : html`<select
                aria-label="Domain"
                value=${domain}
                onChange=${(e) => {
                  setAnchor(null);
                  setHours(new Set());
                  setCut(null);
                  setPlay(false);
                  setDomain(e.target.value);
                }}
              >
                <option value="">All domains</option>
                ${domains.map((d) => html`<option value=${d}>${d}</option>`)}
              </select>
              <button
                data-tour="domains"
                ref=${domainButton}
                onClick=${(e) => {
                  e.currentTarget.focus();
                  inspect("domains");
                }}
              >
                Browse domains
              </button>`
      }
      ${(domain || query || anchor || hours.size > 0 || cut !== null) && html`<button data-tour="clear" onClick=${clear}>Clear filters</button>`}
      ${library && html`<button ref=${libraryButton} onClick=${() => openLibrary("committed")}>Search library</button>`}
    </div>
    ${drill && html`<p class="mx-domain-scope"><strong>${snapshot.domains.rows.some((r) => r.name === drill) ? drill : "Selected domain"}</strong> · ${records.length} of ${entries.length} loaded committed records in view. The map requests up to 250 records for this domain.</p>`}
    ${missingStart && html`<p role="alert">The starting memory is no longer in this view. Exit the thread to return to the map.</p>`}
    ${!missingStart && hours.size > 0 && !thread.length && html`<p role="alert">No loaded records remain in the selected hours. <button onClick=${() => chooseHours(new Set())}>Show all hours</button></p>`}
    <div class="mx-layout" data-record-text=${display.value.text}>
      <section>
        <div
          class="mx-panel"
          ref=${map}
          tabindex="-1"
          role="region"
          aria-label="Memory map and timeline"
        >
          ${anchor && html`<${ThreadRail} names=${names} utc=${utc} records=${records} active=${active} start=${anchor.id} select=${select} exit=${exitThread} />`}
          <${MemoryMap}
            pausePlayback=${() => setPlay(false)}
            names=${names}
            arrivals=${nextArrival ? batch : null}
            pulse=${livePulse}
            snapshot=${snapshot}
            drill=${drill}
            display=${display}
            records=${records}
            record=${active}
            scope=${scope}
            select=${select}
          />
          ${
            nextArrival &&
            html`<div class="mx-row mx-arrivals">
              <div>
                <strong aria-live="polite"
                  >${arrivals.length} new to this view</strong
                >
                <small
                  >Highlighted on refresh. Filing dates may be earlier.</small
                >
              </div>
              <div class="mx-row">
                <button onClick=${() => selectRow(nextArrival.id)}>
                  ${arrivals.length > 1 ? "Review next" : "Review memory"}
                </button>
                <button
                  onClick=${() => {
                    dismiss();
                    map.current?.focus({ preventScroll: true });
                  }}
                >
                  Dismiss highlights
                </button>
              </div>
            </div>`
          }
          ${
            active &&
            html`<button
              class="mx-jump"
              onClick=${() => {
                setPlay(false);
                jump(inspector);
              }}
            >
              Inspect selection
            </button>`
          }
          <details
            class="mx-time mx-time-disclosure"
            data-tour="time"
            open=${timeOpen}
            onToggle=${(e) => setTimeOpen(e.currentTarget.open)}
          >
            <summary class="mx-time-summary">
              <span>Time travel · <b>${cut === null ? (hours.size ? "Selected hours" : "All creation dates") : "Created through " + when(cut, utc)}</b></span>
              ${dates.length > 1 && html`<small aria-live=${play ? "off" : "polite"}>Step ${index + 1} of ${dates.length}</small>`}
            </summary>
            <div class="mx-time-body">
              <div class="mx-row mx-time-controls">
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
                <div class="mx-time-seek">
                <button class="mx-step" aria-label="Previous filing time" title="Previous filing time"
                  aria-disabled=${index <= 0} onClick=${() => step(-1)}>${icon("earlier")}</button>
                <input
                  aria-label="Creation time"
                  aria-valuetext=${index < 0 ? "No filing at or before this time" : when(dates[index], utc) + " · " + (index + 1) + " of " + dates.length}
                  type="range"
                  min="0"
                  max=${Math.max(0, dates.length - 1)}
                  disabled=${dates.length < 2}
                  value=${Math.max(0, index)}
                  onInput=${(e) => seek(+e.target.value)}
                />
                <button class="mx-step" aria-label="Next filing time" title="Next filing time"
                  aria-disabled=${index >= dates.length - 1} onClick=${() => step(1)}>${icon("later")}</button>
                </div>
                <button
                  disabled=${cut === null}
                  onClick=${() => seek(dates.length - 1)}
                >
                  Latest
                </button>
                <select aria-label="Playback speed" title="Playback speed" value=${speed}
                  disabled=${dates.length < 2} onChange=${e => setSpeed(Number(e.currentTarget.value))}>
                  <option value="0.5">0.5×</option>
                  <option value="1">1×</option>
                  <option value="2">2×</option>
                </select>
              </div>
              <${Activity}
                records=${connectedRecords}
                selected=${hours}
                change=${chooseHours}
                loadedAt=${loadedAt}
              />
            </div>
          </details>
        </div>
        <div class="mx-panel mx-list" ref=${list} onKeyDown=${browseRows}>
          <h3>
            ${anchor ? "Thread · Oldest first" : "Memories · Newest first"}
          </h3>
          ${!records.length && html`<p>${entries.length ? "No records in view." : "No committed records returned."}</p>`}
          ${records.map((n) => html`<button class="mx-item" key=${n.id} aria-pressed=${n === active} onClick=${() => selectRow(n.id)}><span>${n.content}</span><small>${nextArrival && batch.ids.has(n.id) && html`<b class="mx-arrival-label">New to view</b>`}${display.value.colors && swatch(n.domain)}${n.domain || "No domain"} · ${compactFilingLabel(n, names)} · ${when(n.time, utc)}${display.value.backing && html`<br />${backingLabel(n)}`}${display.value.signal !== "none" && html`<br />${signalLabel(n, display.value.signal, loadedAt)}`}</small></button>`)}
        </div>
      </section>
      <${PanelDivider} display=${display} details=${true} />
      <${Inspector}
        names=${names}
        disputes=${library && (() => openLibrary("challenged"))}
        loadedAt=${loadedAt}
        colors=${display.value.colors}
        inspector=${inspector}
        list=${list}
        map=${map}
        forget=${forget}
        utc=${utc}
        record=${active}
        empty=${!entries.length}
        inspect=${cut === null ? inspect : null}
        scope=${scope}
        select=${select}
        start=${anchor?.id}
        toggle=${() => {
          setPlay(false);
          setChosen(active.id);
          setAnchor({ id: active.id, cut, hours });
          if (hours.size) {
            const ids = linksFrom(
              active.id,
              new Map(matches.map((n) => [n.id, n])),
            );
            setHours(
              new Set(
                thread.filter((n) => ids.has(n.id)).map((n) => hourOf(n.time)),
              ),
            );
          }
        }}
      />
    </div>
    ${
      tour &&
      html`<${ExplorerTour}
        recordId=${active?.id}
        practice=${tour === "practice"}
        startPractice=${() => setTour("practice")}
        empty=${!entries.length}
        partial=${partial || more}
        historical=${cut !== null}
        close=${() => setTour(null)}
      />`
    }
    ${
      request &&
      (request.kind === "domains"
        ? html`<${DomainBrowser}
            colors=${display.value.colors}
            snapshot=${snapshot}
            review=${target => {
              setupButton.current = "domains";
              setRequest(null);
              setPlay(false);
              connect(null, "federation", target);
            }}
            choose=${(name) => navigate(name, { query, domain, hours, cut, anchor, id: active?.id })}
            close=${() => setRequest(null)}
          />`
        : request.kind === "connections" || request.kind === "verify"
          ? !setupOpen && html`<${Connections}
              sse=${sse}
              verify=${request.kind === "verify"}
              initial=${request.agent ?? (request.kind === "verify" ? "" : active?.agent)}
              resumePath=${request.resumePath}
              review=${connect && reviewSharing}
              records=${records}
              scope=${scope}
              select=${select}
              close=${() => setRequest(current => current === request ? null : current)}
            />`
          : request.kind === "board"
            ? html`<${TaskBoard}
                forget=${forget}
                sse=${sse}
                records=${records}
                select=${select}
                close=${() => setRequest((current) => (current === request ? null : current))}
              />`
            : request.kind === "create-task"
              ? html`<${CreateTask}
                  initialDomain=${drill || domain}
                  domains=${domains}
                  close=${() => setRequest((current) => (current === request ? null : current))}
                />`
              : request.kind === "forget"
                ? html`<${ForgetReview}
                    record=${request.record}
                    send=${forget.send}
                    close=${() => setRequest(null)}
                  />`
                : request.kind === "tags"
                  ? html`<${MemoryTags}
                      record=${request.record}
                      close=${(changed) => {
                        setRequest(null);
                        if (changed) reload();
                      }}
                    />`
                  : request.kind === "audit"
                    ? !setupOpen && html`<${AuditTrail}
                        key=${request.record.id}
                        record=${request.record}
                        sse=${sse}
                        close=${() => setRequest((current) => (current === request ? null : current))}
                      />`
                    : request.kind === "sources"
                      ? !setupOpen && html`<${SourceTrail}
                          key=${request.inspection}
                          lookupID=${request.lookupID}
                          sse=${sse}
                          record=${request.record}
                          resumePath=${request.resumePath}
                          review=${connect && reviewSharing}
                          close=${() => setRequest(current => current === request ? null : current)}
                        />`
                      : html`<${Evidence}
                          key=${request.inspection}
                          readSource=${readSource}
                          sse=${sse}
                          request=${request}
                          records=${records}
                          select=${select}
                          close=${() => setRequest(current => current === request ? null : current)}
                        />`)
    }`;
}

// The event stream signals changes; it is never a source of records. Only
// the dashboard graph can supply the current permitted projection.
function useGraph(sse, initial) {
  const [snapshot, set] = useState(null);
  const [connected, online] = useState(!!sse?.connected);
  const [busy, loading] = useState(false);
  const refresh = useRef();
  // Save navigation coordinates only. Every switch, including Back, reads
  // a new permitted projection instead of replaying the old graph.
  const route = useRef(initial?.mapRoute || { drill: "" });
  function navigate(drill, view) {
    const saved = route.current.saved || view;
    route.current = drill
      ? { drill, saved, view: { cut: view.cut, hours: view.hours } }
      : { drill: "", view: saved };
    refresh.current(true);
  }
  useEffect(() => {
    let disposed = false,
      pending,
      timer,
      retryTimer,
      retry = 0,
      dirty = false;
    function schedule() {
      // Fresh activity or a reconnect supersedes the old projection's
      // backoff. A stale response still retries, even after a long outage.
      retry = 0;
      dirty = true;
      // A fixed window also gives continuous writers a bounded refresh delay.
      if (!timer && !pending && !document.hidden)
        timer = setTimeout(() => load(), 1500);
    }
    async function load(invalidate = false) {
      clearTimeout(timer);
      clearTimeout(retryTimer);
      timer = null;
      dirty = false;
      pending?.abort();
      const controller = new AbortController();
      pending = controller;
      const timeout = setTimeout(() => controller.abort(), 20000);
      if (invalidate) {
        retry = 0;
        set(null);
      }
      loading(true);
      try {
        const scope = route.current.drill;
        const graph = graphSnapshot(
          await fetchGraph(250, "committed", controller.signal, scope),
          scope,
        );
        if (!disposed && pending === controller) {
          set(graph);
          // A validated subset may precede the refreshed map. The server
          // rebuilds it in the background without a second memory event.
          if (!graph.stale) retry = 0;
          else if (!dirty && !document.hidden && retry < 6) {
            retryTimer = setTimeout(() => load(), 1000 * 2 ** retry++);
          }
        }
      } catch {
        if (!disposed && pending === controller) set(false);
      } finally {
        clearTimeout(timeout);
        if (!disposed && pending === controller) {
          pending = null;
          loading(false);
          if (dirty) schedule();
        }
      }
    }
    refresh.current = (invalidate) => {
      retry = 0;
      return load(invalidate);
    };
    const subscriptions = [];
    if (sse) {
      online(sse.connected);
      for (const name of [
        "remember",
        "reinstate",
        "cocommit",
        "import",
        "update",
        "consensus",
        "task",
        "agent",
      ]) {
        subscriptions.push(sse.on(name, schedule));
      }
      for (const name of ["access", "forget", "recovery"]) {
        subscriptions.push(
          sse.on(name, () => {
            route.current = { drill: route.current.drill };
            load(true);
          }),
        );
      }
      subscriptions.push(
        sse.on("connection", ({ connected }) => {
          online(connected);
          if (connected) schedule();
        }),
      );
    }
    function resume() {
      if (!document.hidden && (sse || dirty || retry)) schedule();
    }
    document.addEventListener("visibilitychange", resume);
    load();
    return () => {
      disposed = true;
      clearTimeout(timer);
      clearTimeout(retryTimer);
      pending?.abort();
      document.removeEventListener("visibilitychange", resume);
      for (const unsubscribe of subscriptions) unsubscribe();
    };
  }, [sse]);
  return {
    snapshot,
    connected,
    busy,
    reload: () => refresh.current?.(),
    navigate,
    route: route.current,
  };
}

function MemoryExplorer({ renderLibrary, ...props }) {
  const forget = useForget(props.sse);
  const display = useMapDisplay();
  return renderLibrary
    ? renderLibrary(forget)
    : html`<${ExplorerMap} display=${display} ...${props} forget=${forget} />`;
}

function ExplorerMap({
  display,
  setupOpen,
  repair,
  checkRoster,
  paused,
  connect,
  library,
  initial,
  sse,
  forget,
}) {
  const { snapshot, connected, busy, reload, navigate, route } = useGraph(
    sse,
    initial,
  );
  const activityInspect = useRef(null);
  const retryButton = useRef(null);
  // Capture focus before Preact removes Try again, not when the request
  // starts: the operator may have moved on while waiting for the graph.
  const retryFocused = retryButton.current === document.activeElement;
  useLayoutEffect(() => {
    if (snapshot && retryFocused && document.activeElement === document.body && !paused && !document.hidden)
      document.querySelector('.memory-explorer [data-tour="refresh"]')?.focus();
  }, [snapshot, retryFocused]);
  const setupButton = useRef(null);
  const returnToSetup = useRef(false);
  useLayoutEffect(() => {
    // Access changes withdraw the graph and its controls. Wait for the
    // replacement trigger, without taking focus from another surface.
    if (setupOpen) {
      returnToSetup.current = true;
      return;
    }
    if (!returnToSetup.current || snapshot === null) return;
    returnToSetup.current = false;
    if (document.activeElement === document.body)
      document.querySelector(`.memory-explorer [data-tour="${setupButton.current}"]`)?.focus({ preventScroll: true });
  }, [setupOpen, snapshot]);
  const { notice, modal } = useHistoricalRepair(sse, repair, reload);
  useLayoutEffect(() => {
    forget.refresh.current = reload;
    return () => {
      forget.refresh.current = null;
    };
  }, [forget.refresh, reload]);
  return [
    html`<div class="memory-explorer">
      ${sse && snapshot !== false && html`<${ExplorerActivity} paused=${paused} checkRoster=${checkRoster} sse=${sse} snapshot=${snapshot} inspect=${activityInspect} />`}
      ${notice}
      ${forget.notice((id) => snapshot?.entries?.some((n) => n.id === id))}
      ${
        snapshot === null
          ? html`<p role="status">Loading committed memories…</p>`
          : snapshot === false
            ? html`<p role=${busy ? "status" : "alert"}>
                  ${busy ? "Loading committed memories…" : "Couldn’t load memories. Check your connection and dashboard access."}
                </p>
                <button
                  ref=${retryButton}
                  aria-disabled=${busy}
                  onClick=${() => { if (!busy) reload(); }}
                >Try again</button>
                ${route.drill && html`<button onClick=${() => navigate("", {})}>Back to overview</button>`}`
            : html`<${Workspace}
                activityInspect=${activityInspect}
                display=${display}
                key=${route.drill}
                drill=${route.drill}
                navigate=${navigate}
                view=${route.view}
                saved=${route.saved}
                setupButton=${setupButton}
                setupOpen=${setupOpen}
                paused=${paused || !!modal}
                forget=${forget}
                sse=${sse}
                snapshot=${snapshot}
                connect=${connect}
                library=${library}
                initial=${initial}
                busy=${busy}
                connection=${sse ? connected : null}
                reload=${reload}
              />`
      }
    </div>`,
    modal,
  ];
}

export { MemoryExplorer };
