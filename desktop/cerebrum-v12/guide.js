paths.guide = "M12 6Q7 2 2 5v14q5-3 10 1 5-4 10-1V5q-5-3-10 1v14";
paths.mac = "M3 4h18v13H3zM12 17v3M7 20h10";
paths.remote =
  "M2 12a10 10 0 1 0 20 0a10 10 0 0 0-20 0M2 12h20M12 2q-9 9 0 20 9-11 0-20";
function facts(rows) {
  return `<dl class="facts">${rows.map(([label, value]) => `<dt>${label}</dt><dd>${value}</dd>`).join("")}</dl>`;
}
function recordDetails() {
  const [title, d, a, body, type, conf, time] = memories[selected];
  const event = ledger.find((e) => e.record === selected);
  const sources = ledger.filter((e) => e.supports === selected);
  dialog(
    "Inspect record",
    `<div class="row"><span class="chip">${event.id}</span><span class="tag">Committed</span></div>
 <h3>${title}</h3><p>${body}</p>
 ${facts([
   ["Recorded by", a],
   ["Filed", `${time}, 2026 · ${event.at}`],
   ["Type", type],
   ["Domain", d],
   [
     "Current sharing",
     allowed.has(d) ? "Studio Mac · Read only" : "Local only",
   ],
   ["Reported confidence", conf + "%"],
 ])}
 <p class="muted">Committed means the ledger accepted this record. Confidence is the submitter’s estimate, not independent verification.</p>
 <h3>What supports this record?</h3>
 ${sources.length ? sources.map(eventRow).join("") : '<p class="muted">No source decision is linked in this sample. Related memories alone aren’t evidence.</p>'}
 ${btn("trace:" + selected, "View audit trail", "btn primary")}`,
  );
}
const localTools = [
  "ChatGPT Desktop · Codex",
  "Claude Code",
  "Codex project",
  "Cursor",
  "Windsurf",
  "Claude Desktop",
];
const remoteTools = [
  "ChatGPT",
  "Cursor on another computer",
  "Claude Desktop on another computer",
];
const sampleAgents = new Map([
  ["Rivet", "Codex project"],
  ["Iris", "Claude Desktop"],
  ["Mira", "Cursor"],
]);
function agentPage() {
  return (
    heading(
      "Agents",
      btn("connect", icon("plus", 16) + "Connect agent", "btn primary"),
    ) +
    `<div class="layout"><section class="panel stack"><h2>Agent identities</h2><p class="muted">Select an agent to inspect what it recorded. Access is managed separately.</p>
 <div>${[...sampleAgents].map(([name, tool]) => entry("agent:" + name, name, tool, `<span class="badge">${name[0]}</span>`, name === "Atlas" ? "<small>Simulation</small>" : icon("right"))).join("")}</div></section>
 <section class="panel stack"><h2>Access &amp; activity</h2>${entry("go:access", "Access controls", "Review who can read each domain.", icon("access"))}${entry("go:pipeline", "Messages", "Find conversations by agent.", icon("pipeline"))}${entry("tour", "Guided tour", "Trace a record and try setup.", icon("guide"))}</section></div>`
  );
}
let device = "local",
  toolIndex = 0;
function connection(step = "start") {
  const next = (code, text, cls = "btn primary") =>
    btn("connect:" + code, text, cls);
  const choice = (code, title, detail, glyph) =>
    entry("connect:" + code, title, detail, icon(glyph, 21));
  const tools = () => (device === "local" ? localTools : remoteTools);
  const target = () => tools()[toolIndex];
  const scope = () =>
    device === "remote"
      ? "Remote client"
      : [1, 2, 3].includes(toolIndex)
        ? "Sample project · /Projects/Atlas"
        : "This Mac · App-wide";
  if (step === "start") {
    dialog(
      "Connect an agent",
      `<p>Where does your AI tool run?</p><div>
 ${choice("local", "On this Mac", "Connect a local app or a single project.", "mac")}
 ${choice("remote", "In the cloud or on another computer", "Review remote connection requirements.", "remote")}
 ${entry("go:federation", "Connect another SAGE node", "Use Sharing & sync instead of adding an agent.", icon("federation"))}</div>
 <small>Guided simulation · No settings or permissions will change.</small>`,
    );
  } else if (["local", "remote"].includes(step)) {
    device = step;
    dialog(
      "Choose your AI tool",
      `<small>Step 2 of 3 · ${device === "local" ? "This Mac" : "Remote connection"}</small><div>${tools()
        .map((tool, i) =>
          entry(
            "connect:tool" + i,
            tool,
            device === "remote"
              ? "Remote client"
              : [1, 2, 3].includes(i)
                ? "One project"
                : "App-wide",
          ),
        )
        .join("")}</div>${next("start", "Back", "btn")}`,
    );
  } else if (step.startsWith("tool")) {
    toolIndex = Number(step.slice(4));
    dialog(
      "Review connection",
      `<small>Step 3 of 3 · Sample configuration</small>${facts([
        ["Tool", target()],
        ["Scope", scope()],
        ["Agent identity", "Atlas"],
        ["Other domains", "No access requested"],
        ["Administration", "None"],
      ])}
 <p>${device === "remote" ? "A real remote setup requires a reachable endpoint and explicit authorization. This preview will not expose your node." : "In a live setup, review the destination before SAGE changes the tool’s configuration. Reopen the tool afterward to load the connection."}</p>
 <p class="muted">This adds a temporary sample identity only. It cannot access your memories.</p>
 <div class="between">${next(device, "Back", "btn")}${next("simulate", "Simulate connection")}</div>`,
    );
  } else if (step === "simulate") {
    sampleAgents.set("Atlas", target() + " · " + scope());
    dialog(
      "Simulation complete",
      `<p>Atlas now appears in the sample agent list. No app was configured.</p><h3>How to verify a live connection</h3><p>Start a new session in ${target()} and ask it to check SAGE status. Compare the reported agent identity with the one in Agents before granting access.</p>${next("list", "View agents")}`,
    );
  } else if (step === "list") {
    go("network");
  }
}

let tourView = null;

const coach = $("#coach");
const stops = [
  [
    ".pin.chosen",
    "Inspect a memory",
    "Each point is a record. Lines show relationships, not proof. The selected record shows who filed it and whether the domain is shared.",
    "See the record",
  ],
  [
    ".recordTop",
    "Check what was filed",
    "Rivet filed this fact in Design. “Committed” means the ledger accepted it. Open Inspect record to compare the statement with its sources.",
    "Find its source",
  ],
  [
    ".sources",
    "Follow the evidence",
    "Decision D04 cites messages and observations. Later references appear separately under Cited by.",
    "View the handoff",
  ],
  [
    ".handoffs",
    "Follow responsibility",
    "Rivet handed T41 to Iris. Iris completed it. Mira completed a different follow-up, T42. Each step has a timestamp and an actor.",
    "Rewind to Dec 3",
  ],
  [
    ".handoffs",
    "Look back in time",
    "On Dec 3, only T41 existed. Drag to Dec 12 to see Mira’s follow-up.",
    "Return to latest",
  ],
  [
    "#logRows .entry",
    "Find a conversation",
    "Search by agent, message text or task ID. Try “both trials” to find Mira’s recommendation to Rivet.",
    "Show the message",
  ],
  [
    "#logRows .entry",
    "Read the source message",
    "Open the message to see the observations Mira cited. A message records what someone said; it doesn’t verify the claim.",
    "Find agent setup",
  ],
  [
    '[data-do="connect"]',
    "Connect your first agent",
    "Choose where the tool runs, select the app, then review its identity and requested access. Try it now with a sample agent.",
    "Try setup",
  ],
];
let tourStep = 0,
  restoreTour;
function startTour() {
  pause();
  modal.close();
  const previous = {
    selected,
    domain,
    mode,
    thread,
    cut,
    person,
    kind,
    phrase,
    yaw,
    pitch,
    zoom,
    newest,
  };
  const savedNodes = [...main.childNodes],
    scroll = window.scrollY,
    railPos = rail.scrollTop;
  restoreTour = () => {
    tourView = null;
    ({
      selected,
      domain,
      mode,
      thread,
      cut,
      person,
      kind,
      phrase,
      yaw,
      pitch,
      zoom,
      newest,
    } = previous);
    navigation();
    main.replaceChildren(...savedNodes);
    draw();
    rail.scrollTop = railPos;
    window.scrollTo(0, scroll);
    $('[data-do="tour"]')?.focus({ preventScroll: true });
  };
  tourView = "brain";
  tourStep = 0;
  guideStep();
}
function exercise() {
  if (tourStep === 4) {
    const days = sequence().reverse();
    return `<label>Through <strong id="practiceDate">${dates[cut]}</strong><input type="range" id="practiceTime" min="0" max="${days.length - 1}" value="${days.indexOf(cut)}" aria-valuetext="${dates[cut]}"></label>`;
  }
  if (tourStep === 5)
    return '<label>Search this thread<input type="search" id="practiceSearch" placeholder="both trials" autocomplete="off"></label><small id="practiceCount" role="status">16 events</small>';
  return "";
}
coach.oninput = (e) => {
  if (e.target.id === "practiceTime") {
    jump(sequence().reverse()[+e.target.value]);
    $("#practiceDate").textContent = dates[cut];
    e.target.setAttribute("aria-valuetext", dates[cut]);
  } else if (e.target.id === "practiceSearch") {
    phrase = e.target.value;
    $("#trailSearch").value = phrase;
    $("#logRows").innerHTML = filteredLogs();
    const n = $("#logRows").querySelectorAll(".entry").length;
    $("#practiceCount").textContent = n === 1 ? "1 event" : n + " events";
  } else return;
  positionGuide();
};
function guideStep() {
  const [target, title, text, next] = stops[tourStep];
  mode = tourStep >= 3 && tourStep <= 6 ? "trace" : "brain";
  thread = mode === "trace" ? 0 : -1;
  selected = cut = tourStep === 4 ? 9 : 0;
  domain = "All domains";
  yaw = pitch = 0;
  zoom = 1;
  newest = true;
  resetFilters();
  if (tourStep === 6) phrase = "both trials";
  show();
  if ($("#trailSearch")) $("#trailSearch").value = phrase;
  coach.innerHTML = `<div class="stack">
 <div class="between"><span class="cap">Guided tour · ${tourStep + 1} of ${stops.length}</span><button data-guide="exit" aria-label="End tour">End tour</button></div>
 <h2 id="guideTitle">${title}</h2><p id="guideText">${text}</p>${exercise()}
 <div class="between"><button data-guide="back" ${tourStep === 0 ? "disabled" : ""}>Back</button><button data-guide="next" class="btn primary">${next}${icon("right", 14)}</button></div></div>`;
  if (!coach.open) coach.showModal();
  positionGuide();
  coach.querySelector("input,.primary").focus({ preventScroll: true });
}
function positionGuide() {
  if (!coach.open) return;
  const el = $(stops[tourStep][0]) || $("#logRows");
  el.scrollIntoView({ block: "center", behavior: "instant" });
  const r = el.getBoundingClientRect(),
    gap = 20;
  const w = coach.offsetWidth,
    h = coach.offsetHeight;
  const clamp = (x, max) => Math.max(10, Math.min(max - 10, x));
  let left = r.left + (r.width - w) / 2,
    top = r.bottom + gap;
  if (top + h > innerHeight - 10) {
    if (r.top > h + gap) top = r.top - h - gap;
    else if (r.left > w + gap || innerWidth - r.right > w + gap) {
      left = r.left > w + gap ? r.left - w - gap : r.right + gap;
      top = r.top + (r.height - h) / 2;
    } else {
      window.scrollBy(0, r.top - 16);
      top = el.getBoundingClientRect().bottom + gap;
    }
  }
  const box = el.getBoundingClientRect();
  Object.assign(coach.style, {
    left: clamp(left, innerWidth - w) + "px",
    top: clamp(top, innerHeight - h) + "px",
  });
  const x = Math.max(3, box.left - 6),
    y = Math.max(3, box.top - 6);
  const x2 = Math.min(innerWidth - 3, box.right + 6),
    y2 = Math.min(innerHeight - 3, box.bottom + 6);
  coach.style.setProperty(
    "--hole",
    `polygon(evenodd,0 0,100% 0,100% 100%,0 100%,0 0,${x}px ${y}px,${x2}px ${y}px,${x2}px ${y2}px,${x}px ${y2}px,${x}px ${y}px)`,
  );
}
function exitGuide() {
  coach.close();
  restoreTour?.();
  restoreTour = null;
}
coach.oncancel = (e) => {
  e.preventDefault();
  exitGuide();
};
coach.onkeydown = (e) => {
  if (e.key === "Enter" && e.target.tagName === "INPUT")
    coach.querySelector(".primary").click();
};
coach.onclick = (e) => {
  const choice = e.target.closest("[data-guide]")?.dataset.guide;
  if (!choice) return;
  if (choice === "exit") return exitGuide();
  if (choice === "next" && tourStep === stops.length - 1) {
    exitGuide();
    connection();
    return;
  }
  tourStep += choice === "next" ? 1 : -1;
  guideStep();
};
window.addEventListener("resize", () => {
  if (coach.open) requestAnimationFrame(positionGuide);
});
