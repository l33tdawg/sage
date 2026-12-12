const $ = (s) => document.querySelector(s);
const paths = {
  brain:
    "M12 6C10 0 4 3 5 8C0 10 2 16 5 16C4 21 10 23 12 18C14 23 20 21 19 16C23 15 24 10 19 8C20 3 14 0 12 6V18M5 8Q9 8 8 12M19 16Q15 16 16 12",
  search: "M17 10a7 7 0 1 1-14 0a7 7 0 1 1 14 0M15 15l6 6",
  tasks: "M9 4H5q-2 0-2 2v13q0 2 2 2h14q2 0 2-2V9M8 11l4 4L21 3",
  pipeline: "M3 4h18v13H9l-6 4zM8 9h8M8 13h4",
  import: "M12 3v12m-5-5 5 5 5-5M3 15v5h18v-5",
  network:
    "M13 8a4 4 0 1 1-8 0a4 4 0 1 1 8 0M2 21v-2q0-4 7-4t7 4v2M17 5q6 3 0 6M18 15q4 1 4 5",
  access: "M12 2 3 6v6q0 6 9 10 9-4 9-10V6zM8 12l3 3 5-6",
  federation:
    "M9 5a3 3 0 1 1 6 0a3 3 0 1 1-6 0M2 18a3 3 0 1 1 6 0a3 3 0 1 1-6 0M16 18a3 3 0 1 1 6 0a3 3 0 1 1-6 0M6 15l4-7M14 8l4 7M8 18h8",
  overview: "M2 12h5l3-8 4 16 3-8h5",
  settings: "M3 7h5m4 0h9M3 17h10m4 0h4M8 4h4v6H8zM13 14h4v6h-4z",
  help: "M3 12a9 9 0 1 1 18 0a9 9 0 1 1-18 0M9 9q0-3 3-3t3 3q0 2-3 3v1m0 4v.1",
  list: "M3 6h2m3 0h13M3 12h2m3 0h13M3 18h2m3 0h13",
  right: "M9 5l7 7-7 7",
  back: "M15 5l-7 7 7 7",
  close: "M6 6l12 12M18 6 6 18",
  theme: "M21 13A9 9 0 0 1 11 3a9 9 0 1 0 10 10",
  plus: "M5 12h14M12 5v14",
  minus: "M5 12h14",
  reset: "M4 9a8.5 8.5 0 1 1 0 6M4 3v6h6",
  lock: "M5 10h14v11H5zM8 10V7a4 4 0 0 1 8 0v3M12 14v3",
  note: "M5 3h10l4 4v14H5zM9 11h6M9 15h4",
};
const icon = (name, size = 18) =>
  `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${paths[name]}"/></svg>`;
const btn = (a, label, cls = "btn") =>
  `<button class="${cls}" data-do="${a}">${label}</button>`;
const ic = (a, i, name) =>
  `<button class="ico" data-do="${a}" title="${name}" aria-label="${name}">${icon(i)}</button>`;
const dot = (c) => `<i class="dot" style="--c:${c}"></i>`;
const colors = {
  Design: "#58aaff",
  Engineering: "#43c6a5",
  Research: "#f5aa46",
};
const memories = [
  [
    "Navigation study",
    "Design",
    "Rivet",
    "First-time users looked for Messages in the sidebar. They didn’t expect to find their inbox inside Tasks.",
    "Fact",
    98,
    "2 min ago",
  ],
  [
    "Offline model choice",
    "Engineering",
    "Mira",
    "On this Mac, the small embedding model finished indexing the test library without a network connection.",
    "Observation",
    93,
    "18 min ago",
  ],
  [
    "Interview notes",
    "Research",
    "Iris",
    "Participants wanted to know who could see a memory before deciding whether to share it.",
    "Observation",
    95,
    "34 min ago",
  ],
  [
    "Access preview",
    "Design",
    "Rivet",
    "Show the recipient and the exact domain together before confirming a permission change.",
    "Inference",
    87,
    "1 hr ago",
  ],
  [
    "Restore rehearsal",
    "Engineering",
    "Mira",
    "The rehearsal restored a copy of the node in isolation. The original node stayed untouched.",
    "Fact",
    99,
    "3 hr ago",
  ],
  [
    "Reading patterns",
    "Research",
    "Iris",
    "Short labels helped participants scan the navigation without hovering over icons.",
    "Observation",
    94,
    "Yesterday",
  ],
  [
    "Sidebar decisions",
    "Design",
    "Rivet",
    "Keep navigation consistent between the brain, search results and individual memories.",
    "Fact",
    99,
    "Yesterday",
  ],
  [
    "Index health",
    "Engineering",
    "Mira",
    "The local index finished processing all records in the sample collection.",
    "Fact",
    99,
    "Mon",
  ],
  [
    "Test plan",
    "Research",
    "Iris",
    "Run the same onboarding tasks with VoiceOver and full keyboard navigation.",
    "Fact",
    98,
    "Sun",
  ],
];

const names = {
  brain: "Memory",
  search: "Search",
  import: "Import",
  tasks: "Tasks",
  pipeline: "Messages",
  network: "Agents",
  access: "Access controls",
  federation: "Sharing & sync",
  overview: "Node health",
  settings: "Settings",
  help: "Help",
};
const groups = {
  overview: {
    "My Mac": [
      "Node status",
      "Consensus & chain activity",
      "Memory engine",
      "Connected peers",
      "Agent activity",
    ],
    Recovery: ["Restart node", "Back up & restore", "Check for updates"],
  },
  settings: {
    Node: ["Overview", "Connection", "Security", "Maintenance", "Updates"],
    Memory: [
      "Recall",
      "Memory gate",
      "Embedding model",
      "Reranker",
      "Agent instructions",
    ],
    Experience: ["Appearance", "Text size & motion", "Run setup again"],
  },
  network: {
    "Connected agents": ["Rivet", "Mira", "Iris"],
    Connect: ["Add an agent", "Connect an AI tool", "Remote access"],
    Manage: ["Agent activity", "Recover memories", "Remove an agent"],
  },
  access: {
    "Who has access?": ["Design", "Engineering", "Research"],
    Permissions: [
      "Agent permissions",
      "Access groups",
      "Federation permissions",
      "Review requests",
    ],
  },
  federation: {
    "Connected nodes": ["Studio Mac"],
    "Connect a node": ["Invite a node", "Join another node"],
    Manage: [
      "Shared domains",
      "Sync groups",
      "Route status",
      "Revoke a connection",
    ],
  },
  import: {
    "Choose a source": [
      "ChatGPT",
      "Claude.ai",
      "Gemini",
      "Grok",
      "Claude Code",
      "Any AI / API",
      "SAGE Backup",
    ],
    Review: ["Preview memories", "Import history"],
  },
  help: {
    "Get started": ["Run setup again", "Connect an AI tool", "Search memories"],
    "Understand SAGE": [
      "Memory types",
      "Privacy and sharing",
      "Troubleshooting",
    ],
  },
};
let selected = 0,
  domain = "All domains",
  mode = "brain",
  yaw = 0,
  pitch = 0,
  zoom = 1;
const page = () => tourView || location.hash.slice(2).split("?")[0] || "brain";
const rail = $("#rail"),
  main = $("#main"),
  modal = $("dialog");
const allowed = new Set(["Engineering"]);

// Newest first. Dates represent recorded observations, not a rewind of node state.
const dates = [
  "Dec 12",
  "Dec 11",
  "Dec 10",
  "Dec 9",
  "Dec 8",
  "Dec 7",
  "Dec 6",
  "Dec 5",
  "Dec 4",
  "Dec 3",
  "Dec 2",
  "Dec 1",
];
const threads = ["Finding messages", "Offline recall", "Sharing boundaries"];
const threadIds = [0, 1, 2, 2, 1, 0, 0, 1, 2, 0, 1, 0];
memories.push(
  [
    "Inbox hidden in Tasks",
    "Research",
    "Iris",
    "Four people looked for an inbox before opening Tasks. Two gave up without finding the message.",
    "Observation",
    91,
  ],
  [
    "Local model baseline",
    "Engineering",
    "Mira",
    "For the first trial we used a small local index and a clean machine with no cached model.",
    "Fact",
    99,
  ],
  [
    "Where does a reply land?",
    "Design",
    "Rivet",
    "We placed replies in the task board because most early messages concerned work. Will people know where to look?",
    "Inference",
    63,
  ],
);
memories[0][0] = "A dedicated inbox";
memories[0][3] =
  "The design team chose a dedicated inbox after two trials. Conversations keep a link to their original task.";
memories[6][0] = "Try a visible inbox";
memories[6][3] =
  "Test a separate Messages destination alongside Tasks. Keep the existing task links intact.";
memories[5][3] =
  "With a labeled Messages entry, all five participants found the reply without opening the task board.";
memories.forEach((m, i) => (m[6] = dates[i]));
// Source, target, kind, explanation. Topic membership alone creates no edge.
const edges = [
  [
    11,
    9,
    "Challenges",
    "The test challenged the assumption that people would look inside Tasks.",
  ],
  [9, 6, "Informed", "The missed replies motivated a separate inbox."],
  [6, 5, "Tested by", "Participants tried the new placement."],
  [5, 0, "Supports", "The trial supported a dedicated destination."],
  [6, 0, "Developed into", "The proposal became a navigation decision."],
  [9, 0, "Motivated", "The original missed replies explain the design change."],
  [8, 2, "Guided", "The interview script prompted the privacy questions."],
  [
    2,
    3,
    "Related",
    "Both records describe checking the audience before sharing.",
  ],
  [10, 7, "Measured by", "The baseline used this index."],
  [7, 4, "Used in", "The rehearsal included the completed index."],
  [4, 1, "Informed", "The restore test guided the local configuration."],
  [9, 8, "Related", "Both studies looked at first-use behavior."],
  [6, 3, "Related", "Both designs make a hidden action visible."],
];
let thread = -1,
  cut = 0,
  timer = null;
const sequence = () =>
  memories
    .map((_, i) => i)
    .filter(
      (i) =>
        (thread < 0 || threadIds[i] === thread) &&
        (domain === "All domains" || domain === memories[i][1]),
    );
const shown = () => sequence().filter((i) => i >= cut);
function pause() {
  clearInterval(timer);
  timer = null;
}
function jump(i) {
  if (i == null) return;
  cut = selected = i;
  refresh();
}
function step(delta) {
  const seq = sequence();
  const i = seq.indexOf(cut);
  if (seq[i - delta] == null) {
    pause();
    refresh();
    return;
  }
  jump(seq[i - delta]);
  if (timer && cut === seq[0]) {
    pause();
    refresh();
  }
}
function refresh() {
  if ($("#transport")) {
    const play = $('[data-do="play"]');
    const label = timer ? "Pause" : "Play timeline";
    play.title = label;
    play.setAttribute("aria-label", label);
    play.innerHTML = icon(timer ? "pause" : "play");
  }
  const curr = document.activeElement;
  const focus = curr?.id;
  const action = curr?.dataset.do;
  const map = $(".map");
  if (!map) {
    if (page() !== "brain") {
      pause();
      return;
    }
    resetFilters();
    $(".inspector").outerHTML = inspector();
    if (mode === "trace")
      $("#transport").nextElementSibling.outerHTML = trail();
    else $("#historyList").innerHTML = shown().map(row).join("");
    timeview();
    return;
  }
  $("#pins").replaceChildren();
  $(".inspector").outerHTML = inspector();
  $("#legend").innerHTML = legend();
  timeview();
  $("#historyList").innerHTML = shown().map(row).join("");
  $("#thread").value = thread;
  draw();
  if (focus) document.getElementById(focus)?.focus({ preventScroll: true });
  else if (action)
    document
      .querySelector(`[data-do="${action}"]`)
      ?.focus({ preventScroll: true });
}

// Frozen illustrative event ledger. "owner" is the task assignee, not the
// recording agent or permission holder. Only explicit citations are evidence.
const work = [
  {
    day: 11,
    at: "09:10",
    by: "Rivet",
    kind: "Assigned",
    owner: "Rivet",
    id: "T41",
    text: "Investigate why people miss replies.",
  },
  {
    day: 11,
    at: "11:35",
    by: "Rivet",
    to: "Iris",
    kind: "Message",
    id: "M20",
    text: "Please test whether new users can find an incoming reply. Avoid prompting them to open Tasks.",
  },
  {
    day: 9,
    at: "09:02",
    by: "Rivet",
    owner: "Iris",
    kind: "Handoff",
    id: "T41",
    text: "Iris takes over the inbox study from Rivet.",
  },
  {
    day: 9,
    at: "15:32",
    by: "Iris",
    to: "Rivet",
    kind: "Message",
    id: "M21",
    text: "Four of five looked for an inbox. Two stopped before they found the reply.",
    refs: [9],
  },
  {
    day: 9,
    at: "16:15",
    by: "Iris",
    kind: "Completed",
    id: "T41",
    text: "Discovery study complete. Filed the observed behavior.",
    refs: [9],
  },
  {
    day: 6,
    at: "08:20",
    by: "Iris",
    owner: "Mira",
    kind: "Assigned",
    id: "T42",
    text: "Follow-up to T41: prototype a separate inbox and repeat the test.",
  },
  {
    day: 6,
    at: "15:00",
    by: "Mira",
    to: "Iris",
    kind: "Message",
    id: "M22",
    text: "The new sidebar puts Messages next to Tasks. Can you repeat the exercise?",
    refs: [6],
  },
  {
    day: 5,
    at: "16:00",
    by: "Iris",
    to: "Mira",
    kind: "Message",
    id: "M23",
    text: "All five found the reply. This was a small trial, not a general usability result.",
    refs: [5],
  },
  {
    day: 5,
    at: "16:30",
    by: "Mira",
    kind: "Completed",
    id: "T42",
    text: "Delivered the labeled inbox prototype and recorded the retest.",
    refs: [6, 5],
  },
  {
    day: 0,
    at: "09:20",
    by: "Mira",
    to: "Rivet",
    kind: "Message",
    id: "M24",
    text: "Both trials are attached. Recommend a separate inbox, keeping links back to Tasks.",
    refs: [9, 5],
  },
  {
    day: 0,
    at: "10:10",
    by: "Rivet",
    kind: "Decision",
    id: "D04",
    supports: 0,
    sources: ["M21", "M23", "M24"],
    text: "Two missed replies in the first trial, none in the second. Adopt a labeled inbox for this design. The sample is too small to infer that labels alone caused the improvement.",
    refs: [9, 6, 5],
  },
];
memories[6][2] = "Mira";
memories[0][4] = "Fact";
memories[0][5] = 86;
const ledger = [
  ...work,
  ...memories.map(([title, , by, text], day) => ({
    day,
    at: "12:00",
    by,
    kind: "Memory",
    text: title + " · " + text,
    id: "R" + (100 - day),
    record: day,
  })),
].sort((x, y) => y.day - x.day || x.at.localeCompare(y.at));
function logs(i) {
  return ledger.filter(
    (e) =>
      e.day >= (page() === "brain" ? cut : 0) &&
      threadIds[e.day] === threadIds[i],
  );
}
function eventLabel(e) {
  return `${e.by}${e.to ? " → " + e.to : e.owner && e.by !== e.owner ? " → " + e.owner : ""}`;
}
function eventRow(e) {
  return entry(
    "event:" + ledger.indexOf(e),
    eventLabel(e) + " · " + e.kind,
    `${dates[e.day]} · ${e.at} · ${e.id}<br>${e.text}`,
    `<span class="badge">${icon(e.to ? "pipeline" : e.kind === "Memory" ? "note" : e.kind === "Decision" ? "federation" : "tasks", 16)}</span>`,
  );
}
function eventCard(e) {
  const citations = e.refs || [];
  const sources = (e.sources || []).map((id) => work.find((e) => e.id === id));
  dialog(
    e.kind + " · " + e.id,
    `<div class="between"><strong>${eventLabel(e)}</strong><small>${dates[e.day]} · ${e.at}</small></div>
 <p class="detail">${e.text}</p>${e.supports != null ? "<h3>Resulting fact</h3>" + row(e.supports) : ""}
 ${e.owner ? `<p>Assigned to ${e.owner}</p>` : ""}
 ${sources.length ? `<h3>Source messages</h3><div>${sources.map(eventRow).join("")}</div>` : ""}
 ${citations.length ? `<h3>Cited memories</h3><div>${citations.map(row).join("")}</div>` : ""}
 ${e.record != null ? row(e.record) : ""}
 ${btn("trace:" + e.day, "See in " + threads[threadIds[e.day]], "btn primary")}`,
  );
}
let newest = true,
  person = "",
  kind = "",
  phrase = "";
function filteredLogs() {
  const subset = logs(selected).filter(
    (e) =>
      (!person || [e.by, e.to, e.owner].includes(person)) &&
      (!kind || e.kind === kind) &&
      matches(e, phrase),
  );
  return (
    (newest ? subset.reverse() : subset).map(eventRow).join("") ||
    "<small>No matching activity in this period.</small>"
  );
}
const matches = (e, q) =>
  q
    .toLowerCase()
    .trim()
    .split(/\s+/)
    .every((w) =>
      [
        e.text,
        e.kind,
        eventLabel(e),
        dates[e.day],
        e.id,
        threads[threadIds[e.day]],
      ]
        .join(" ")
        .toLowerCase()
        .includes(w),
    );
function navigation() {
  const nav = (k) =>
    `<button data-do="go:${k}" ${page() === k ? 'aria-current="page"' : ""}>${icon(k)}${names[k]}${k === "pipeline" && !read ? '<span class="count">1</span>' : ""}</button>`;
  rail.innerHTML =
    `<div class="brand row"><svg width="32" height="32" viewBox="0 0 32 32" aria-hidden="true"><rect width="32" height="32" rx="9" fill="#17324b"/><g transform="translate(4 4)" stroke="white" fill="none" stroke-width="1.65"><path d="${paths.federation}"/></g></svg>SAGE<span>12</span></div>` +
    Object.entries({
      Workspace: ["brain", "search", "tasks", "pipeline", "import"],
      Governance: ["network", "access", "federation"],
    })
      .map(
        ([name, keys]) =>
          `<div class="cap">${name}</div>` + keys.map(nav).join(""),
      )
      .join("") +
    `<div style="flex:1;min-height:28px"></div>${nav("settings")}${nav("help")}<button class="node" data-do="go:overview">${dot("#32b687")}<span class="grow">My Mac<br><small>Node health</small></span>${icon("right", 15)}</button>`;
  $("#bar").innerHTML =
    `<span id="menu">${ic("menu", "list", "Menu")}</span>${ic("back", "back", "Go back")}${ic("forward", "right", "Go forward")}<button class="search" data-do="find">${icon("search", 16)}<span>Search<span class="wide"> memories & messages</span></span><kbd>⌘ K</kbd></button><span class="chip sample">Sample data</span>${btn("tour", icon("guide", 16) + "Guided tour", "btn tourBtn")}${ic("theme", "theme", "Switch theme")}`;
}
function entry(
  action,
  label,
  desc = "",
  before = "",
  after = icon("right", 16),
  active = false,
) {
  return btn(
    action,
    `${before}<span class="grow"><strong>${label}</strong>${desc ? `<small>${desc}</small>` : ""}</span>${after}`,
    "entry" + (active ? " active" : ""),
  );
}
const row = (i) => {
  const [title, d, a, , , , time] = memories[i];
  return entry(
    "memory:" + i,
    title,
    d + " · " + a,
    dot(colors[d]),
    `<small>${time}</small>`,
    selected === i,
  );
};

function inspector() {
  const [title, d, a, body, type, conf, time] = memories[selected];
  const visible = page() === "brain" ? shown() : memories.map((_, i) => i);
  const links = edges.filter(
    ([from, to]) =>
      [from, to].includes(selected) &&
      visible.includes(from) &&
      visible.includes(to),
  );
  const th = threadIds[selected];
  const records = logs(selected);
  const people = [
    ...new Set(records.flatMap((e) => [e.by, e.to, e.owner]).filter(Boolean)),
  ];
  const ev = records.filter((e) => e.supports === selected);
  const backlinks = records.filter((e) => e.refs?.includes(selected));
  return `<section class="panel stack inspector" aria-label="Selected memory">
 <div class="recordTop stack"><div class="between"><span class="cap">R${100 - selected} · ${type}</span><span class="tag">● Committed</span></div>
 <div class="row"><span class="chip">${dot(colors[d])} &nbsp;${d}</span><small>${time} · ${conf}% confidence</small></div><h2>${title}</h2><p class="detail">${body}</p>
 <div class="between">${btn("agent:" + a, `<span class="badge">${a[0]}</span>By ${a}`, "link")}
 ${btn("scope:" + d, icon(allowed.has(d) ? "federation" : "lock", 14) + (allowed.has(d) ? "Studio Mac" : "Local only"), "btn")}</div>
 ${btn("record", icon("note", 15) + "Inspect record", "btn")}
 </div><hr><div class="cap">Subject thread</div>
 <h3>${threads[th]}</h3><div class="row">${people.map((p) => btn("person:" + p, p, "chip")).join("")}</div>
 ${btn("trace:" + selected, icon("overview", 16) + "Trace history · " + records.length + " events", "btn primary")}
 ${mode === "trace" ? btn("focusThread:" + th, "Show thread on brain", "btn") : ""}
 ${ev.length ? `<div class="sources"><div class="cap">Supporting records</div>${ev.map((e) => entry("event:" + ledger.indexOf(e), e.kind + " · " + e.id, eventLabel(e), icon(e.to ? "pipeline" : "note", 16))).join("")}</div>` : ""}
 ${backlinks.length ? `<div><div class="cap">Cited by</div>${backlinks.map((e) => entry("event:" + ledger.indexOf(e), e.kind + " · " + e.id, eventLabel(e), icon(e.to ? "pipeline" : "note", 16))).join("")}</div>` : ""}
 <div><div class="cap">Connected memories</div>${
   links
     .map(([from, to, rel, why]) => {
       const target = from === selected ? to : from;
       return entry(
         "memory:" + target,
         memories[target][0],
         `${from === selected ? "Outgoing" : "Incoming"} · ${rel}<br>${why}`,
         dot(colors[memories[target][1]]),
       );
     })
     .join("") || '<p class="muted">No connections in this view.</p>'
 }</div></section>`;
}
function trail() {
  const logsHere = logs(selected);
  const choices = (id, label, arr, val) =>
    `<select id="${id}" aria-label="${label}"><option value="">${label}</option>${[...new Set(arr.filter(Boolean))].map((x) => `<option ${val === x ? "selected" : ""}>${x}</option>`).join("")}</select>`;
  return `<section class="panel stack"><div class="cap">Audit trail · Through ${dates[cut]}</div><h2>${threads[threadIds[selected]]}</h2>
 <div class="handoffs">${logsHere
   .filter((e) => e.owner || e.kind === "Completed")
   .map((e) =>
     btn(
       "event:" + ledger.indexOf(e),
       `<small>${e.id} · ${dates[e.day]}</small><strong>${e.owner || e.by}</strong><span>${e.kind}</span>`,
       "handoff " + e.kind,
     ),
   )
   .join("")}</div>
 <div class="between"><span class="cap">Recorded events</span>${btn("order", newest ? "Newest first ↓" : "Oldest first ↑", "link")}</div>
 <input type="search" id="trailSearch" aria-label="Search this thread" placeholder="Search messages, evidence or task ID">
 <div class="row actions">${choices(
   "person",
   "All contributors",
   logsHere.flatMap((e) => [e.by, e.to, e.owner]),
   person,
 )}${choices(
   "kind",
   "All events",
   logsHere.map((e) => e.kind),
   kind,
 )}</div>
 <div id="logRows">${filteredLogs()}</div></section>`;
}

const heading = (title, actions = "") =>
  `<div class="between heading"><h1>${title}</h1><div class="row actions">${actions}</div></div>`;
function filter() {
  return `<select aria-label="Filter by domain" id="domain">${["All domains", ...Object.keys(colors)].map((d) => `<option ${domain === d ? "selected" : ""}>${d}</option>`).join("")}</select>`;
}

function transport() {
  const seq = sequence().reverse(),
    i = seq.indexOf(cut);
  return `<div class="between"><div class="row">${ic("prev", "back", "Previous date")}${ic("play", timer ? "pause" : "play", timer ? "Pause" : "Play timeline")}${ic("next", "right", "Next date")}<strong>${dates[cut]}, 2026</strong></div>
 ${btn("now", cut === seq.at(-1) ? "Latest" : "Jump to latest", "link")}</div>
 <div class="timebar">
 <div class="ticks">${seq.map((n, j) => `<i style="--x:${(100 * j) / Math.max(1, seq.length - 1)}%;--n:${ledger.filter((e) => e.day === n).length};--c:${j <= i ? "var(--accent)" : "var(--line)"}"></i>`).join("")}</div>
 <input type="range" id="scrub" min="0" max="${seq.length - 1}" value="${i}" aria-label="Explore through date" aria-valuetext="${dates[cut]}">
 <div class="between"><small>${dates[seq[0]]}</small><small>Drag to see earlier records</small><small>${dates[seq.at(-1)]}</small></div></div>`;
}
function legend() {
  return `<div class="row legend">${[...new Set(shown().map((i) => memories[i][1]))].map((d) => `<span>${dot(colors[d])} &nbsp;${d}</span>`).join("")}</div>`;
}
function home() {
  return (
    heading(
      "Memory",
      `<div class="seg">${["brain", "list", "trace"].map((k) => btn("mode:" + k, icon(k === "trace" ? "overview" : k, 16) + { brain: "Brain", list: "List", trace: "Audit trail" }[k], mode === k ? "on" : "")).join("")}</div>` +
        btn("connect", icon("plus", 15) + "Connect agent", "btn primary"),
    ) +
    `<div class="layout"><div class="grow">
 <div class="toolbar row actions"><select id="thread" aria-label="Subject thread"><option value="-1">All threads</option>${threads.map((t, i) => `<option value="${i}" ${thread === i ? "selected" : ""}>${t}</option>`).join("")}</select>${filter()}${btn("resetAll", "Reset", "link")}</div>
 ${
   mode === "brain"
     ? `<div class="map"><canvas aria-label="Rotatable memory map. Use arrow keys to turn the model." tabindex="0"></canvas><div class="mapHint">Select a point to inspect · Drag to rotate</div><div id="pins"></div>
 <div id="legend">${legend()}</div><div class="tools row">${ic("out", "minus", "Zoom out")}${ic("in", "plus", "Zoom in")}${ic("reset", "reset", "Reset view")}${ic("expand", "expand", "Toggle focus view")}</div></div>`
     : ""
 }
 <section id="transport" aria-label="Timeline">${transport()}</section>
 ${mode === "trace" ? trail() : `<div class="between listhead"><h2>Memories</h2><small>Newest first</small></div><div id="historyList">${shown().map(row).join("")}</div>`}
 </div>${inspector()}</div>`
  );
}
paths.play = "M6 4l13 8-13 8z";
paths.pause = "M8 5v14M16 5v14";
paths.expand = "M4 9V4h5M15 4h5v5M20 15v5h-5M9 20H4v-5";

const points = atob("MESH_DATA"),
  verts = [];
for (let i = 0; i < points.length; i += 3)
  verts.push([
    points.charCodeAt(i) - 128,
    points.charCodeAt(i + 1) - 128,
    points.charCodeAt(i + 2) - 128,
  ]);
const nodes = [
  [23, 29, 65],
  [-47, -18, 37],
  [62, -13, 40],
  [-53, 49, 33],
  [33, 64, 34],
  [18, -48, 50],
  [-80, 6, 6],
  [75, 32, 25],
  [-12, -7, 80],
  [-61, -44, 41],
  [62, -28, 40],
  [-21, 54, 23],
];
function draw() {
  const canvas = $("canvas");
  if (!canvas) return;
  const ctx = canvas.getContext("2d"),
    w = canvas.clientWidth,
    h = canvas.clientHeight,
    r = Math.min(window.devicePixelRatio || 1, 2);
  canvas.width = w * r;
  canvas.height = h * r;
  ctx.scale(r, r);
  const s = Math.min(w / 310, h / 285) * zoom,
    c = Math.cos(yaw),
    b = Math.sin(yaw),
    u = Math.cos(pitch),
    v = Math.sin(pitch);
  function project([x, y, z]) {
    let depth = z * c - x * b;
    return [
      w / 2 + (x * c + z * b) * s,
      h / 2 - (y * u - depth * v) * s,
      (depth * u + y * v) / 125,
    ];
  }
  ctx.globalCompositeOperation = "lighter";
  for (const vert of verts) {
    const [x, y, z] = project(vert);
    ctx.fillStyle = z > 0 ? "#a4d7ea" : "#5596bf";
    ctx.globalAlpha = 0.19 + (0.33 * (z + 1)) / 2;
    ctx.fillRect(x, y, 1.12 * r ** 0.15, 1.12 * r ** 0.15);
  }
  ctx.globalAlpha = 1;
  const coords = nodes.map(project);
  const ids = shown();

  for (const i of ids) {
    const [x, y] = coords[i],
      col = colors[memories[i][1]];
    let glow = ctx.createRadialGradient(x, y, 0, x, y, 46);
    glow.addColorStop(0, col + "95");
    glow.addColorStop(1, col + "00");
    ctx.fillStyle = glow;
    ctx.fillRect(x - 46, y - 46, 92, 92);
    for (const [from, to] of edges) {
      if (i !== from || !ids.includes(to)) continue;
      const [endX, endY] = coords[to];
      const active = i === selected || to === selected;
      ctx.lineWidth = active ? 1.8 : 1;
      ctx.strokeStyle = active ? "#e1f7ffde" : "#89b8d48e";
      ctx.beginPath();
      ctx.moveTo(x, y);
      ctx.quadraticCurveTo((x + endX) / 2, (y + endY) / 2 - 38, endX, endY);
      ctx.stroke();
    }
  }
  const pins = $("#pins");
  if (!pins.children.length)
    pins.innerHTML = ids
      .map(
        (i) =>
          `<button class="pin ${i === selected ? "chosen" : ""}" aria-label="${memories[i][0]}" data-do="memory:${i}" style="--c:${colors[memories[i][1]]}"></button>`,
      )
      .join("");
  ids.forEach((i, k) => {
    const [x, y] = coords[i];
    Object.assign(pins.children[k].style, { left: x + "px", top: y + "px" });
  });
}

let read = false;
const tasks = [
  ["Review the navigation study", "Rivet", 0, false],
  ["Verify offline recall", "Mira", 1, false],
  ["Prepare participant script", "Iris", 2, true],
];
const act = (label) =>
  Object.hasOwn(colors, label)
    ? "scope:" + label
    : ["Rivet", "Iris", "Mira"].includes(label)
      ? "agent:" + label
      : "preview:" + label;
function results(q, quick = false) {
  const match = (s) => s.toLowerCase().includes(q.toLowerCase().trim());
  const pages = Object.keys(names)
    .filter((k) => match(names[k]))
    .map((k) => entry("go:" + k, names[k], "", icon(k)));
  const actions = [
    ...new Set(Object.values(groups).flatMap((o) => Object.values(o).flat())),
  ].filter(match);
  const memoriesFound = memories
    .map((_, i) => i)
    .filter((i) => match(memories[i].join(" ")))
    .map(row);
  const mail = work
    .filter((e) => e.to && matches(e, q))
    .map(eventRow)
    .join("");
  return (
    (quick
      ? pages.join("") +
        actions.map((a) => entry(act(a), a, "", icon("right"))).join("")
      : "") +
      memoriesFound.join("") +
      (mail ? "<h3>Messages</h3>" + mail : "") ||
    '<p class="muted">No matches. Try an agent name or a domain.</p>'
  );
}
function show() {
  navigation();
  let k = page();
  if (!Object.hasOwn(names, k)) k = "brain";
  if (k === "brain") main.innerHTML = home();
  else if (k === "network") main.innerHTML = agentPage();
  else if (k === "search")
    main.innerHTML =
      heading("Search") +
      `<div class="layout"><div class="stack"><input type="search" id="query" aria-label="Search memories" placeholder="Search memories and messages by text or agent"><div id="results">${results("")}</div></div>${inspector()}</div>`;
  else if (k === "tasks")
    main.innerHTML =
      heading("Tasks") +
      `<div class="tiles">${[false, true].map((done) => `<section class="panel"><h2>${done ? "Completed" : "Open"}</h2>${tasks.map(([title, a, m, d], i) => (d === done ? entry("task:" + i, title, a, icon("tasks")) : "")).join("")}</section>`).join("")}</div>`;
  else if (k === "pipeline")
    main.innerHTML =
      heading("Messages") +
      `<div class="panel stack"><div class="row"><span class="badge">R</span><h3>Rivet</h3><small>${read ? "Read" : "Unread"} · 2 min ago</small></div><p>Could you check the navigation study before we move Messages out of Tasks?</p>${entry("memory:0", "Navigation study", "Design · Local memory", icon("note"))}<div class="row">${btn("task:0", "Open linked task")}${!read ? btn("read", "Mark as read", "btn primary") : ""}</div></div>`;
  else
    main.innerHTML =
      heading(names[k]) +
      `<div class="tiles">${Object.entries(groups[k])
        .map(
          ([title, items]) =>
            `<section class="panel stack"><h3>${title}</h3><div>${items.map((item) => entry(act(item), item, Object.hasOwn(colors, item) ? (allowed.has(item) ? "Studio Mac · Read only" : "Local only") : "")).join("")}</div></section>`,
        )
        .join("")}</div>`;
  if (k === "pipeline")
    main.innerHTML +=
      '<section class="panel stack" style="margin-top:18px"><h2>Thread messages</h2><input id="mailSearch" aria-label="Search messages" placeholder="Search messages, IDs or contributors"><div id="mailRows">' +
      work
        .filter((e) => e.to)
        .reverse()
        .map(eventRow)
        .join("") +
      "</div></section>";

  draw();
}
function dialog(title, content) {
  modal.innerHTML = `<div class="stack"><div class="between"><h2>${title}</h2>${ic("close", "close", "Close")}</div>${content}</div>`;
  modal.setAttribute("aria-label", title);
  if (!modal.open) modal.showModal();
  modal.querySelector("input, .primary")?.focus();
}
function scope(d) {
  const shared = allowed.has(d);
  dialog(
    d + " access",
    `<p>${shared ? "Studio Mac can read this domain. Removing access stops future reads. It cannot erase information already seen." : "Only local agents with access can read this domain. Granting Studio Mac read access would include every memory below and future additions."}</p><div>${memories.map((m, i) => (m[1] === d ? row(i) : "")).join("")}</div>
 <p class="muted">Sample data only. No real permissions change.</p>
 <div class="between">${btn("close", "Cancel")}${btn("grant:" + d, shared ? "Remove sample access" : "Allow sample reads", "btn primary")}</div>`,
  );
}

function go(k) {
  modal.close();
  rail.classList.remove("open");
  if (k === page()) show();
  else location.hash = "/" + k;
}
function run(a) {
  const [cmd, arg] = a.split(":");
  if (cmd !== "play" && timer) {
    pause();
    refresh();
  }
  if (
    ![
      "expand",
      "memory",
      "prev",
      "next",
      "play",
      "now",
      "reset",
      "in",
      "out",
    ].includes(cmd)
  )
    document.body.classList.remove("focus");
  timelineAction(cmd, arg);
  switch (cmd) {
    case "connect":
      if (arg === "remove") {
        sampleAgents.delete("Atlas");
        go("network");
        break;
      }
      connection(arg);
      break;
    case "tour":
      startTour();
      break;
    case "record":
      recordDetails();
      break;
    case "order":
      newest = !newest;
      $('[data-do="order"]').textContent = newest
        ? "Newest first ↓"
        : "Oldest first ↑";
      $("#logRows").innerHTML = filteredLogs();
      break;
    case "go":
      go(arg);
      break;
    case "menu":
      rail.classList.toggle("open");
      break;
    case "back":
      history.back();
      break;
    case "forward":
      history.forward();
      break;
    case "theme":
      document.documentElement.classList.toggle("dark");
      break;
    case "mode":
      if (arg === "trace") trace(selected);
      else {
        mode = arg;
        show();
      }
      break;
    case "in":
      zoom = Math.min(1.6, zoom + 0.15);
      draw();
      break;
    case "out":
      zoom = Math.max(0.55, zoom - 0.15);
      draw();
      break;
    case "reset":
      zoom = 1;
      yaw = pitch = 0;
      draw();
      break;
    case "close":
      modal.close();
      break;
    case "scope":
      scope(arg);
      break;
    case "grant":
      allowed.has(arg) ? allowed.delete(arg) : allowed.add(arg);
      modal.close();
      show();
      break;
    case "preview":
      if (["Connect an AI tool", "Add an agent"].includes(arg))
        return connection();
      if (arg === "Appearance") return run("theme");
      if (arg === "Search memories") return go("search");
      if (
        arg === "Studio Mac" ||
        arg === "Shared domains" ||
        arg === "Privacy and sharing"
      )
        return go("access");
      dialog(
        arg,
        `<p>This is a proposed entry point in the ${names[page()] || "SAGE"} workspace. The live controls are not connected in this study.</p>${btn("close", "Back to sample")}`,
      );
      break;
    case "find":
      dialog(
        "Find anything",
        `<input type="search" id="quick" aria-label="Find anything" placeholder="Memories, agents, pages and actions"><div id="results">${results("", true)}</div>`,
      );
      break;
    case "agent":
      if (arg === "Atlas")
        return dialog(
          "Atlas",
          facts([
            ["Sample identity", sampleAgents.get("Atlas")],
            ["Real access", "None"],
          ]) + btn("connect:remove", "Remove sample identity", "btn"),
        );
      dialog(
        arg,
        `<p>Memories recorded by ${arg}</p><div>${memories.map((m, i) => (m[2] === arg ? row(i) : "")).join("")}</div>${btn("go:access", "Review access controls")}`,
      );
      break;
    case "memory": {
      const q = $("#query")?.value;
      selected = Number(arg);
      if (!shown().includes(selected)) {
        thread = mode === "trace" ? threadIds[selected] : -1;
        domain = "All domains";
        cut = sequence()[0];
      }
      if (page() !== "brain" && page() !== "search") mode = "brain";
      resetFilters();
      if (page() === "search" && !modal.open) {
        show();
        $("#query").value = q;
        $("#results").innerHTML = results(q);
      } else go("brain");
      requestAnimationFrame(() => {
        if (innerWidth <= 760) $(".inspector")?.scrollIntoView();
        else if (mode === "trace") window.scrollTo(0, 0);
      });
      break;
    }
    case "read":
      read = true;
      show();
      break;
    case "task": {
      const [name, agent, id, done] = tasks[arg];
      dialog(
        name,
        `<p>${agent} · ${done ? "Completed" : "Open"}</p>${entry("memory:" + id, memories[id][0], "Linked memory", icon("note"))}${btn("finish:" + arg, done ? "Reopen task" : "Mark complete", "btn primary")}`,
      );
      break;
    }
    case "finish":
      tasks[arg][3] = !tasks[arg][3];
      go("tasks");
      break;
  }
}
document.addEventListener("click", (e) => {
  const action = e.target.closest("[data-do]")?.dataset.do;
  if (
    rail.classList.contains("open") &&
    !rail.contains(e.target) &&
    action !== "menu"
  ) {
    rail.classList.remove("open");
    return;
  }
  if (!action) return;
  const keyboard = !e.detail;
  run(action);
  if (keyboard && !modal.open && !coach.open) {
    const match = Array.from(document.querySelectorAll("button[data-do]")).find(
      (b) => b.dataset.do === action && b.offsetWidth,
    );
    match?.focus();
  }
});
modal.addEventListener("close", () => {
  if (!modal.open) modal.replaceChildren();
});
document.addEventListener("input", (e) => {
  if (["query", "quick"].includes(e.target.id))
    e.target.nextElementSibling.innerHTML = results(
      e.target.value,
      e.target.id === "quick",
    );
});

function resetFilters() {
  kind = phrase = person = "";
}
function trace(i) {
  pause();
  resetFilters();
  selected = i;
  thread = threadIds[i];
  domain = "All domains";
  if (i < cut || !sequence().includes(cut)) cut = sequence()[0];
  mode = "trace";
  go("brain");
}
function chooseThread(id) {
  resetFilters();
  thread = id;
  domain = "All domains";
  cut = sequence()[0];
  selected = cut;
  show();
}
function timeview() {
  const scrub = $("#scrub");
  if (!scrub) return;
  const idx = sequence().reverse().indexOf(cut);
  scrub.value = idx;
  scrub.setAttribute("aria-valuetext", dates[cut]);
  $("#transport strong").textContent = dates[cut] + ", 2026";
  $("#transport .link").textContent =
    cut === sequence()[0] ? "Latest" : "Jump to latest";
  document
    .querySelectorAll(".ticks i")
    .forEach((tick, i) =>
      tick.style.setProperty("--c", i <= idx ? "var(--accent)" : "var(--line)"),
    );
}
function filterChange(e) {
  const el = e.target;
  switch (el.id) {
    case "thread":
      pause();
      chooseThread(+el.value);
      $("#thread").focus();
      break;
    case "domain":
      pause();
      resetFilters();
      domain = el.value;
      thread = -1;
      selected = cut = sequence()[0];
      if (mode === "trace") mode = "list";
      show();
      $("#domain").focus();
      break;
    case "person":
      person = el.value;
      $("#logRows").innerHTML = filteredLogs();
      break;
    case "kind":
      kind = el.value;
      $("#logRows").innerHTML = filteredLogs();
      break;
  }
}
document.addEventListener("input", (e) => {
  if (e.target.id === "scrub") {
    pause();
    jump(sequence().reverse()[+e.target.value]);
  } else if (e.target.id === "trailSearch") {
    phrase = e.target.value;
    $("#logRows").innerHTML = filteredLogs();
  } else if (e.target.id === "mailSearch") {
    $("#mailRows").innerHTML =
      work
        .filter((x) => x.to && matches(x, e.target.value))
        .reverse()
        .map(eventRow)
        .join("") || "No matching messages.";
  }
});
let wheelAt = 0;
document.addEventListener(
  "wheel",
  (e) => {
    if (coach.open || !e.target.closest("#transport") || e.ctrlKey) return;
    const delta = Math.abs(e.deltaX) > Math.abs(e.deltaY) ? e.deltaX : e.deltaY;
    if (!delta) return;
    e.preventDefault();
    if (Date.now() - wheelAt > 170) {
      pause();
      step(Math.sign(delta));
      wheelAt = Date.now();
    }
  },
  { passive: false },
);
function timelineAction(cmd, arg) {
  switch (cmd) {
    case "resetAll":
      mode = "brain";
      zoom = 1;
      yaw = pitch = 0;
      chooseThread(-1);
      break;
    case "focusThread":
      mode = "brain";
      chooseThread(+arg);
      break;
    case "event":
      eventCard(ledger[+arg]);
      break;
    case "trace":
      trace(+arg);
      break;
    case "person":
      trace(selected);
      person = arg;
      show();
      break;
    case "expand":
      document.body.classList.toggle("focus");
      draw();
      break;
    case "now":
      jump(sequence()[0]);
      break;
    case "prev":
      step(-1);
      break;
    case "next":
      step(1);
      break;
    case "play":
      if (timer) {
        pause();
        refresh();
        break;
      }
      if (cut === sequence()[0]) jump(sequence().at(-1));
      timer = setInterval(() => step(1), 1700);
      refresh();
      break;
  }
}

document.onchange = filterChange;
document.onkeydown = (e) => {
  if (coach.open || modal.open) return;
  if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
    e.preventDefault();
    run("find");
  }
  if (e.key === "Escape") {
    rail.classList.remove("open");
    document.body.classList.remove("focus");
    draw();
  }
  if (e.key === "Enter" && e.target.id === "quick")
    e.target.nextElementSibling.querySelector("button")?.click();
  if (e.target.tagName === "CANVAS" && e.key.startsWith("Arrow")) {
    e.preventDefault();
    yaw += e.key === "ArrowLeft" ? -0.12 : e.key === "ArrowRight" ? 0.12 : 0;
    pitch += e.key === "ArrowUp" ? 0.12 : e.key === "ArrowDown" ? -0.12 : 0;
    draw();
  }
};
document.onpointerdown = (e) => {
  if (e.target.tagName === "CANVAS") e.target.setPointerCapture(e.pointerId);
};
document.onpointermove = (e) => {
  if (
    e.target.tagName === "CANVAS" &&
    e.target.hasPointerCapture(e.pointerId)
  ) {
    yaw += e.movementX / 120;
    pitch += e.movementY / 120;
    draw();
  }
};
window.onhashchange = () => {
  pause();
  if (coach.open) exitGuide();
  document.body.classList.remove("focus");
  show();
  window.scrollTo(0, 0);
};
/*GUIDE*/
window.onresize = draw;
show();
