import { Practice, SharingPractice } from "./memory-practice.js?v=1";

const { useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;

// Use controls that are actually present. No tour step needs to read a
// second record, open a conversation, or start an enrollment on its own.
function buildSteps(root, { empty, partial, historical }) {
  const steps = [];
  const target = (id) => root.querySelector(`[data-tour="${id}"]`);
  function add(id, title, body, action) {
    const element = target(id);
    if (element) steps.push({ element, title, body, action });
  }
  const selected = target("author");
  if (empty) {
    add(
      "scope",
      "Start with a memory",
      partial
        ? "This is a partial result. Refresh when the node is ready. An empty view doesn’t mean nothing was filed."
        : "This view shows committed memories. After an agent files its first memory and the ledger accepts it, refresh to see it here.",
    );
    add(
      "refresh",
      "Check for new records",
      "Refresh requests a fresh snapshot. You can take the tour again once the map has records to inspect.",
    );
  } else if (!selected) {
    add(
      "clear",
      "Find a record",
      "No records match the current view. Clear filters to restore all loaded dates, domains and records. Your filters stay in place during this tour.",
    );
  } else {
    steps.push({
      element: root.querySelector(".mx-views"),
      title: "Choose a memory",
      body: root.querySelector(".mx-flat")
        ? "Read each link from the selected memory. Choose a linked record to make it the new selection. Switch to 3D brain for the wider map."
        : "Drag or use arrow keys to rotate. Select a point or list item, then choose Center to bring it into view. Switch to 2D links to read each relationship.",
    });
    add(
      "sources",
      "Follow the evidence",
      "View source trail checks the local ledger. S marks sources and D marks derived records. An exclamation mark flags a challenge. Edit tags organizes the memory without changing its domain.",
      "Open source trail",
    );
    add(
      "author",
      "Check who filed it",
      "Filed by identifies the submitting agent. Reported confidence is the agent’s estimate. Committed means the ledger accepted the record, not that the claim is true.",
    );
    add(
      "ownership",
      "Trace responsibility",
      "See who picked up or closed work. Search task references by ID, or start from a handoff to check the agents’ messages. Open board card shows the task’s current status.",
      "Inspect ownership",
    );
    add(
      "contributors",
      "Browse contributions",
      "Choose an agent to browse what they filed. The map keeps everyone in view. Open Path from start to see who filed each memory and when. At Latest, Check source opens the evidence without moving your selection.",
    );
    add(
      "thread",
      "Read a thread",
      "Follow thread to browse connected memories by date and contributor. Exit thread returns to this memory and date.",
    );
  }
  if (!empty) {
    const time = target("time");
    if (historical)
      add(
        "time",
        "Return to the present",
        "This view is rewound. Latest returns to the end of the selected time range and enables current sources, task ownership and message lookup.",
      );
    else if (!time.querySelector("input").disabled)
      add(
        "time",
        "Explore time",
        "Open Activity by hour to select hours in UTC. Play at your own speed or step through filing times with the buttons beside the slider. Rotating the brain pauses playback. Links reflect the loaded snapshot.",
      );
    add(
      "search",
      "Narrow the view",
      (partial ? "Only a partial set is loaded. " : "") +
        "Search covers loaded excerpts, tags, agents and IDs. " +
        (root.querySelector(".mx-domain-scope")
          ? "Back to overview restores your earlier filters."
          : "Domain filters those results. Browse domains loads a separate map for one domain."),
      "Focus search",
    );
  }
  if (!historical) {
    if (target("mentions"))
      add(
        "mentions",
        "Find the conversation",
        "Check cited requests, replies and ID mentions for this memory. In Agent connections, check what one agent sent or received, or search a pair’s conversation. A mention alone doesn’t verify a citation.",
        "Find references",
      );
    else
      add(
        "messages",
        "Search agent messages",
        "Filter by delivery status or search by agent, text or ID. New note lets you review the recipient before sending. Inspect completion shows timing and any available journal.",
        "Open message search",
      );
    add(
      "create-task",
      "Plan a task",
      "Review the description and domain before creating a task. Once the ledger confirms it, you can open the board card without leaving this map.",
      "Start a draft",
    );
  }
  add(
    "activity",
    "Watch this SAGE",
    "Live activity shows this SAGE now, even on a rewound map. Pause to read. Check a committed memory’s source trail or search messages near a notification. Timing alone can’t identify the message.",
  );
  add(
    "connect",
    "Connect an agent",
    "Choose where your tool runs or register a separate identity. After setup, check the agent’s ID and activity. Finishing this tour won’t connect anything.",
    "Open setup",
  );
  add(
    "networks",
    "Share with another network",
    "Open a connection to see agents on each side. Showing an agent does not share memories. Under What I share, Read lets them look things up. If you offer Copy and they choose Save here, they can back up their copies. You keep the originals.",
    "Open networks",
  );
  return steps;
}

// Dialog dimensions can differ from viewport pixels with CEREBRUM text zoom.
// Measure in screen coordinates, then translate to the dialog's own space.
function place(dialog, element) {
  const card = dialog.querySelector(".mx-coach");
  const ring = dialog.querySelector(".mx-spot");
  const frame = dialog.getBoundingClientRect();
  const scale = frame.width / dialog.clientWidth;
  const w = dialog.clientWidth,
    h = dialog.clientHeight;
  const bounds = element.getBoundingClientRect();
  const clamp = (v, limit) => Math.max(10, Math.min(v, limit - 10));
  const left = clamp((bounds.left - frame.left) / scale - 5, w);
  const right = clamp((bounds.right - frame.left) / scale + 5, w);
  let top = clamp((bounds.top - frame.top) / scale - 5, h);
  let bottom = clamp((bounds.bottom - frame.top) / scale + 5, h);
  // At high zoom a centered control may have no room above or below.
  // Reflow alongside it first. For large targets (e.g. the canvas) keep
  // a strip visible and let the instructions scroll.
  const gap = 14;
  const side = Math.floor(Math.max(left, w - right) - gap - 10);
  const reserve = Math.min(64, bottom - top);
  const vertical = Math.floor(Math.max(bottom, h - top) - reserve - gap - 10);
  const beside = side >= 260 && h <= 540;
  card.style.maxWidth = beside ? side + "px" : "";
  card.style.maxHeight = beside ? "" : Math.max(80, vertical) + "px";
  const box = card.getBoundingClientRect();
  const cw = box.width / scale,
    ch = box.height / scale;
  const cx = clamp((left + right - cw) / 2, w - cw);
  const cy = clamp((top + bottom - ch) / 2, h - ch);
  let x = cx,
    y = cy;
  if (w - right >= cw + gap + 10) x = right + gap;
  else if (left >= cw + gap + 10) x = left - cw - gap;
  else if (h - bottom >= ch + gap + 10) y = bottom + gap;
  else if (top >= ch + gap + 10) y = top - ch - gap;
  else if ((top + bottom) / 2 < h / 2) {
    y = h - ch - 10;
    bottom = Math.min(bottom, y - gap);
  } else {
    y = 10;
    top = Math.max(top, y + ch + gap);
  }
  Object.assign(card.style, { left: x + "px", top: y + "px" });
  Object.assign(ring.style, {
    left: left + "px",
    top: top + "px",
    width: Math.max(0, right - left) + "px",
    height: Math.max(0, bottom - top) + "px",
  });
}

// Follow the current board without selecting a different network, opening
// message content or activating a control that could change access.
function networkSteps(root) {
  const steps = [];
  function add(selector, title, body, action) {
    const element = root.querySelector(selector);
    if (element) steps.push({ element, title, body, action });
  }
  add(".fc-view-switch", "Choose how to explore",
    "In 3D, select a network to fly in. Select empty space to pull back. List shows every loaded match, including agents that don’t fit on the map.");
  add(".fc-directory-scope select", "Who can find my agents?",
    "Switching networks here only changes your view. On the map, select a network and choose Check agent visibility to see its saved rule. Listing agents doesn’t share memories.");
  add(".fc-metrics", "Check the connection",
    "Reachable means a recent check succeeded. Sharing can still be paused. Incoming and outgoing count recent deliveries on this SAGE, not everything stored on the other network.");
  add(".fc-inspector-empty", "Choose a network or agent",
    "Select a network to check its identity and sharing rules. Select an agent to see who can exchange messages. Take this tour again with a selection for help with those controls.");
  add(".fc-vitals", "Check who runs this network",
    "Compare the network ID with the one its operator gives you. A familiar name or address alone doesn’t identify a network.");
  add(".fc-local-messages > .btn-primary", "Send a note as yourself",
    "Operator notes stay on this SAGE. Check the local agent’s full ID before sending. Received and sent history can include exchanges with other networks.");
  add(".fc-contacts > summary", "Who can exchange messages?",
    root.querySelector(".fc-scope")
      ? "Both networks must allow messaging. Under a listed local contact, choose View conversation to search what this SAGE kept for this pair and network. Opening history doesn’t mark messages read or give access to memories."
      : "Choose Check agent visibility under a network to see whether its listing rule includes this agent. Both sides must allow messaging. To find a conversation, select the agent on the other network, then look for your local contact.",
    "Go to messaging contacts");
  add(".fc-scope", "Check the network before changing access",
    "Even when you select one agent, the controls below apply to the whole connection. Use Manage memory sharing to narrow a topic. Pause stops sharing and work requests for everyone on this link. Removing trust means pairing again.");
  add(".fc-activity h3", "Read recent activity",
    "The list follows your selection. Choose Show all for more of the latest 100 records from the past day. Inspect opens the remote agent or, if the agent isn’t listed, the network. Check the network ID when names look alike.");
  add(".fc-log-filter select", "Trace a message or reply",
    "Search by network, agent or ID. Only the log changes. For message text, choose View retained conversation, then Find linked message. Delivery doesn’t mean someone read it.",
    "Go to message log");
  return steps;
}

function ExplorerTour(props) {
  const ref = useRef();
  const [steps, setSteps] = useState([]);
  const [i, setIndex] = useState(0);
  const [sharing, setSharing] = useState(false);
  const practicing = sharing || props.practice;
  const step = practicing ? null : steps[i];
  const action = useRef(null);
  // Live refreshes can replace the record behind a tour action. A tour
  // started without a selection is valid, and practice uses only samples.
  const initialRecord = useRef(props.recordId);
  useLayoutEffect(() => {
    if (!practicing && initialRecord.current !== props.recordId) props.close();
  }, [props.recordId]);
  useLayoutEffect(() => {
    const el = ref.current;
    const root = props.board?.current || el.closest(".memory-explorer");
    const containers = [root, root.querySelector("aside")];
    if (props.board) {
      containers.push(root.querySelector(".fc-inspector-selection"), root.querySelector(".fc-activity"));
      for (let node = root.parentElement; node; node = node.parentElement)
        if (node.scrollHeight > node.clientHeight) containers.push(node);
    }
    const scroll = containers
      .filter(Boolean)
      .map((node) => [node, node.scrollTop]);
    const trigger = props.trigger?.current || document.activeElement;
    setSteps(props.board ? networkSteps(root) : buildSteps(root, props));
    el.showModal();
    return () => {
      if (el.open) el.close();
      for (const [node, y] of scroll) node.scrollTop = y;
      if (trigger?.isConnected) trigger.focus({ preventScroll: true });
      const target = action.current;
      if (target?.isConnected) {
        target.focus();
        if (target.tagName === "BUTTON") target.click();
      }
    };
  }, []);
  useLayoutEffect(() => {
    if (!step) return;
    const dialog = ref.current;
    const element = step.element;
    function update() {
      element.scrollIntoView({
        block: "center",
        inline: "nearest",
        behavior: "instant",
      });
      place(dialog, element);
    }
    const card = dialog.querySelector(".mx-coach");
    card.scrollTop = 0;
    update();
    const focus = card.scrollHeight > card.clientHeight ? "h2" : ".mx-primary";
    dialog.querySelector(focus).focus({ preventScroll: true });
    const observer = new ResizeObserver(update);
    for (const part of [dialog, card, element]) observer.observe(part);
    window.addEventListener("resize", update);
    return () => {
      observer.disconnect();
      window.removeEventListener("resize", update);
    };
  }, [step]);
  function end(tryStep = false) {
    if (tryStep) action.current = step.element;
    // Unmount first. The layout cleanup closes the native dialog and
    // restores focus; a queued close event must not dismiss a new tour.
    props.close();
  }
  function practiceKey(e) {
    // Search fields can consume Escape before the native dialog sees it.
    if (e.key === "Escape" && !e.isComposing) {
      e.preventDefault();
      end();
    }
  }
  function key(e) {
    if (e.key === "ArrowLeft" || e.key === "ArrowRight") {
      e.preventDefault();
      setIndex(
        Math.max(
          0,
          Math.min(steps.length - 1, i + (e.key === "ArrowLeft" ? -1 : 1)),
        ),
      );
    }
  }
  return html`<dialog
    class=${practicing ? "mx-practice" : "mx-tour"}
    ref=${ref}
    onCancel=${(e) => {
      e.preventDefault();
      end();
    }}
    onKeyDown=${practicing ? practiceKey : key}
    aria-labelledby="mx-coach-title"
    aria-describedby="mx-coach-body"
  >
    ${
      sharing
        ? html`<${SharingPractice} finish=${() => end()} />`
        : props.practice
          ? html`<${Practice}
              finish=${() => end()}
              setup=${() => {
                action.current = ref.current
                  .closest(".memory-explorer")
                  .querySelector('[data-tour="connect"]');
                end();
              }}
            />`
          : html`<div class="mx-spot" aria-hidden="true"></div>`
    }
    ${
      step &&
      html`<div class="mx-coach">
        <div class="mx-row">
          <small>${props.board ? "Network tour" : "Quick tour"} · ${i + 1} of ${steps.length}</small>
          <button class="mx-exit" onClick=${() => end()}>End tour</button>
        </div>
        <div class="mx-track" aria-hidden="true">
          ${steps.map((_, j) => html`<i class=${j <= i ? "filled" : ""}></i>`)}
        </div>
        <div aria-live="polite" aria-atomic="true">
          <h2 id="mx-coach-title" tabindex="-1">${step.title}</h2>
          <p id="mx-coach-body">${step.body}</p>
        </div>
        ${i === 0 && !props.board && html`<button class="mx-try" onClick=${props.startPractice}>Practice with sample data →</button>`}
        ${(i === 0 || step.element.dataset.tour === "networks") && html`<button class="mx-try" onClick=${() => setSharing(true)}>Practice sharing safely →</button>`}
        ${step.action && html`<button class="mx-try" onClick=${() => end(true)}>${step.action} <span aria-hidden="true">↗</span></button>`}
        <div class="mx-row">
          <button disabled=${i === 0} onClick=${() => setIndex(i - 1)}>
            Back
          </button>
          <button
            class="mx-primary"
            onClick=${() => (i === steps.length - 1 ? end() : setIndex(i + 1))}
          >
            ${i === steps.length - 1 ? "Done" : "Next"}
          </button>
        </div>
      </div>`
    }
  </dialog>`;
}

export { ExplorerTour };
