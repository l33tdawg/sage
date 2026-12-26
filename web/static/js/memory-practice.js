import { TopicChanges } from "./access-guide.js";
import { Brain } from "./memory-brain.js?v=1";

const { useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;

// A self-contained case. Never pass these IDs or the search phrase to a
// live inspector. Only the final setup action can leave the exercise.
const pins = [
  ["D04", "Inbox decision", [0, 16, 30]],
  ["S1", "First trial", [-81, -23, 5]],
  ["S2", "Retest", [81, -23, 5]],
].map(([id, title, point], i) => ({
  id,
  title,
  point,
  label: id,
  description: "Map point " + id + ": " + title,
  color: i ? "#68d9bd" : "#76bdff",
  links: i
    ? [{ id: "D04", directed: true, out: true }]
    : ["S1", "S2"].map((id) => ({ id, directed: true, out: false })),
}));
const messages = [
  [
    "M24",
    "Mira → Rivet",
    "Both trials are attached. Recommend a separate inbox, keeping links back to Tasks.",
  ],
  ["M23", "Iris → Mira", "All five found the reply. This was a small trial."],
  [
    "M21",
    "Iris → Rivet",
    "Four of five looked for an inbox. Two stopped before they found the reply.",
  ],
];
const events = [
  [1, "09:10", "Rivet takes T41", "Investigate missed replies."],
  [3, "09:02", "Rivet hands T41 to Iris", "Iris takes over the study."],
  [3, "16:15", "Iris completes T41", "Two of five people missed the reply."],
  [6, "08:20", "Iris assigns T42 to Mira", "Try a separate inbox."],
  [7, "16:30", "Mira completes T42", "All five found the reply in the retest."],
];
const setupChoices = [
  ["local", "On this computer", "Choose the app or project running alongside SAGE, then review its configuration."],
  ["remote", "Tool on another computer", "Choose the remote client and check how it reaches this node before connecting."],
  ["agent", "Register a named agent", "Register a separate identity. Review the exact agent ID, role and access before approval."],
];
const steps = [
  [
    "Select the decision",
    "Why did the team add an inbox? Choose D04 on the brain or in the list.",
  ],
  [
    "Check the record",
    "Rivet filed this decision. What does Committed tell you?",
  ],
  [
    "Inspect the sources",
    "Choose View source trail. Compare the observations Rivet cited.",
  ],
  ["Trace the handoff", "Rivet started the research. Who completed T41?"],
  [
    "Follow the work forward",
    "Move the date from Dec 3 to Dec 12. Look for T42, the follow-up task, and see who completed it.",
  ],
  [
    "Find the recommendation",
    "Search the sample messages and select Mira’s recommendation to Rivet. Try “both trials” or a name.",
  ],
  [
    "Check the citation",
    "Choose Find citing memories to see whether the filer explicitly cited this message.",
  ],
  [
    "Connect an agent",
    "Choose how you would connect your tool. You’re still in practice.",
  ],
];

function Practice({ finish, setup }) {
  const [i, step] = useState(0),
    [answers, set] = useState({});
  const change = (key, value) => set((prev) => ({ ...prev, [key]: value }));
  function choice(key, value, text) {
    return html`<button
      aria-pressed=${answers[key] === value}
      onClick=${() => change(key, value)}
    >
      ${text}
    </button>`;
  }
  const ok = [
    answers.pin === "D04",
    answers.status === "ledger",
    answers.sources,
    answers.owner === "Iris",
    answers.day === 12,
    answers.message === "M24",
    answers.citation,
    answers.tool,
  ][i];
  const day = answers.day ?? 3;
  const query = (answers.search || "").trim().toLowerCase();
  const matches = query
    ? messages.filter((row) => row.join(" ").toLowerCase().includes(query))
    : [];
  function timeline(date) {
    return html`<ol class="mx-case-history">
      ${events.filter(([d]) => d <= date).map(([d, time, what, why]) => html`<li><small>Dec ${d} · ${time} UTC</small><strong>${what}</strong>${why}</li>`)}
    </ol>`;
  }
  function exercise() {
    switch (i) {
      case 0:
        return html`<div class="mx-trail">
            <${Brain}
              trail=${true}
              records=${pins}
              active=${answers.pin}
              select=${(id) => change("pin", id)}
            />
          </div>
          <div class="mx-case-choices">
            ${pins.map((n) => choice("pin", n.id, n.id + " · " + n.title))}
          </div>`;
      case 1:
        return html`<small>D04 · Design · Dec 12, 10:10 UTC</small>
          <h3>Keep Messages separate from Tasks</h3>
          <p>Filed by Rivet · Committed</p>
          <div class="mx-case-choices">
            ${choice("status", "truth", "The decision is correct")}${choice("status", "ledger", "The ledger accepted the record")}
          </div>`;
      case 2:
        return html`<small>D04 · Filed by Rivet</small>
          <h3>Keep Messages separate from Tasks</h3>
          <button
            aria-expanded=${!!answers.sources}
            onClick=${() => change("sources", !answers.sources)}
          >
            View source trail
          </button>
          ${
            answers.sources &&
            html`<p>
                <b>S1 · First trial</b><br />Iris observed two missed replies
                among five participants.
              </p>
              <p>
                <b>S2 · Retest</b><br />All five found the reply with the new
                inbox.
              </p>`
          }`;
      case 3:
        return html`${timeline(3)}
          <div class="mx-case-choices">
            ${["Rivet", "Iris", "Mira"].map((name) => choice("owner", name, name))}
          </div>`;
      case 4:
        return html`<label
            >Through Dec ${day}<input
              type="range"
              min="3"
              max="12"
              value=${day}
              aria-label="Sample cutoff"
              aria-valuetext=${"Dec " + day}
              onInput=${(e) => change("day", Number(e.target.value))} /></label
          >${timeline(day)}`;
      case 5:
        return html`<label
            >Search sample messages<input
              type="search"
              autocomplete="off"
              value=${answers.search || ""}
              placeholder="both trials"
              onInput=${(e) => set({ ...answers, search: e.target.value, message: null })}
          /></label>
          <p role="status">${!query ? "Enter a name or phrase to search the sample."
            : !matches.length ? "No matches. Try “both trials”."
            : matches.length === 1 ? "1 sample message" : matches.length + " sample messages"}</p>
          <div class="mx-case-choices">
            ${matches.map(([id, route, text]) => choice("message", id, html`<b>${id} · ${route}</b><br />${text}`))}
          </div>`;
      case 6:
        return html`<small>M24 · Dec 12, 09:20 UTC</small>
          <h3>${messages[0][1]}</h3>
          <p>${messages[0][2]}</p>
          <button
            aria-expanded=${!!answers.citation}
            onClick=${() => change("citation", !answers.citation)}
          >
            Find citing memories
          </button>
          ${answers.citation && html`<p><b>D04 · Cited the request</b><br />Filed by Rivet at 10:10 UTC. The decision followed Mira’s recommendation by 50 minutes.</p>`}`;
      case 7: {
        const selected = setupChoices.find(([id]) => id === answers.tool);
        return html`<div class="mx-case-choices">
            ${setupChoices.map(([id, label]) => choice("tool", id, label))}
          </div>
          ${selected && html`<p>${selected[2]}</p>
              <small>Opening live setup ends practice. Choose <strong>${selected[1]}</strong> again
                in the setup menu. Nothing is selected or connected for you.</small>
              <button class="mx-live-setup" onClick=${setup}>
                Leave practice and open live setup ↗
              </button>`
          }`;
      }
    }
  }
  const feedback = [
    ok
      ? "D04 is the decision. S1 and S2 are its sources."
      : answers.pin
        ? "That’s an observation. Select D04 to inspect the decision."
        : "",
    ok
      ? "Committed tells you the filing was accepted. Check the evidence separately."
      : answers.status
        ? "The ledger records the claim. It can’t establish that the decision was right."
        : "",
    ok
      ? "The two small trials support a design choice. They can’t tell us whether the label alone caused the improvement."
      : "",
    ok
      ? "Iris completed T41 after Rivet handed it over."
      : answers.owner
        ? "Look for the completion event on Dec 3."
        : "",
    ok
      ? "Mira completed T42, a separate follow-up. Iris still completed T41."
      : "",
    ok
      ? "M24 is the recommendation. Now check whether Rivet cited it."
      : answers.message
        ? "Check who sent this message and who received it."
        : "",
    ok
      ? "The citation records what Rivet used. An ID mention alone would only be a clue."
      : "",
    "Finishing returns you to your workspace without changing any settings.",
  ][i];
  return html`<${PracticeFrame}
    titleText="Inbox study"
    steps=${steps}
    i=${i}
    step=${step}
    ok=${ok}
    feedback=${feedback}
    finish=${finish}
    >${exercise()}<//
  >`;
}

function PracticeFrame({
  titleText,
  steps,
  i,
  step,
  ok,
  feedback,
  feedbackRef,
  finish,
  children,
}) {
  const title = useRef();
  useLayoutEffect(() => {
    const el = title.current;
    el.closest(".mx-practice-body").scrollTop = 0;
    el.focus({ preventScroll: true });
  }, [i]);
  return html`<div class="mx-row mx-case-top">
      <strong>Practice · Sample data</strong
      ><button onClick=${finish}>End practice</button>
    </div>
    <div class="mx-practice-body">
      <div class="mx-case-guide">
        <small>${titleText} · Step ${i + 1} of ${steps.length}</small>
        <progress
          max=${steps.length}
          value=${i + 1}
          aria-label="Practice progress"
        ></progress>
        <h2 tabindex="-1" id="mx-coach-title" aria-describedby="mx-coach-body" ref=${title}>${steps[i][0]}</h2>
        <p id="mx-coach-body">${steps[i][1]}</p>
      </div>
      <section class="mx-case-example" aria-label="Sample exercise" key=${i}>
        ${children}
      </section>
      <div role="status" class="mx-case-note" ref=${feedbackRef} tabindex="-1">${feedback}</div>
    </div>
    <div class="mx-row mx-case-nav">
      <button disabled=${!i} onClick=${() => step(i - 1)}>Back</button>
      <button
        class="mx-primary"
        disabled=${!ok}
        onClick=${i === steps.length - 1 ? finish : () => step(i + 1)}
      >
        ${i === steps.length - 1 ? "Finish practice" : "Continue"}
      </button>
    </div>`;
}
export { Practice };

const sharingSteps = [
  [
    "Check one agent at a time",
    "Iris has two agents on North. Find the one that can add a new training budget note without being able to change existing notes.",
  ],
  [
    "Choose who can ask",
    "Now you manage South. Before North shares the budget, block live budget lookups for Sam’s personal agent. Leave the project agent unblocked. Save the sample limits.",
  ],
  [
    "Share one topic",
    "Let South look up the training budget without sharing payroll or offering copies. The networks are connected, but North hasn’t shared anything yet.",
  ],
  [
    "Agree to keep a copy",
    "South needs a copy of the training budget. Offer Copy on North, then choose Save here on South. Both sides must agree.",
  ],
  [
    "Stop sharing the budget by topic",
    "South saved a copy. North has since shared two topics through an agent called Training desk. Clear Read for the budget and check what South can still see.",
  ],
  [
    "Keep the schedule, hide the budget",
    "Training desk owns both topics. Stop sharing through this agent, but keep the separate rule for the course schedule.",
  ],
  [
    "Prevent copying from restarting",
    "North no longer offers Copy. South still has Save here selected. Clear it and save the change so copying won’t restart if North offers Copy again.",
  ],
  [
    "Check what remains",
    "North stopped sharing the budget after South saved a copy. What can South still back up?",
  ],
];

export function SharingPractice({ finish }) {
  const [i, step] = useState(0);
  const [writer, setWriter] = useState("");
  const [limits, saveLimits] = useState({ personal: false, project: false });
  const [draft, editLimits] = useState(limits);
  const dirty = draft.personal !== limits.personal || draft.project !== limits.project;
  const [savedCopy, saveCopy] = useState(false);
  const [copyDraft, editCopy] = useState(false);
  function applyCopy(save) {
    focusResult.current = true;
    if (save) saveCopy(copyDraft);
    else editCopy(savedCopy);
  }
  const feedbackRef = useRef();
  const focusResult = useRef(false);
  function applyLimits(save) {
    focusResult.current = true;
    if (save) saveLimits(draft);
    else editLimits(limits);
  }
  useLayoutEffect(() => {
    // Saving and discarding disable the button. Focus the updated explanation.
    if (!focusResult.current) return;
    focusResult.current = false;
    feedbackRef.current.focus();
  }, [limits, draft, savedCopy, copyDraft]);
  const [department, setDepartment] = useState(false);
  const [budget, setBudget] = useState(false);
  const [offer, setOffer] = useState(false);
  const [accept, setAccept] = useState(false);
  const [ownerRead, setOwnerRead] = useState(true);
  const [scheduleRead, setScheduleRead] = useState(true);
  const [stop, setStop] = useState(false);
  const [answer, setAnswer] = useState("");
  const ready = [
    writer === "notes",
    !dirty && limits.personal && !limits.project,
    budget && !department,
    offer && accept,
    stop,
    !ownerRead && scheduleRead,
    !savedCopy,
    answer === "copy",
  ][i];
  const feedback = [
    writer === "notes"
      ? "Notes can add a memory. Its group grants Write, but not Modify. Neither agent can share this topic with another network just because it can read it."
      : writer
        ? "Review can read the note. Its read-only profile blocks changes, even though the group includes Write. Check Notes next."
        : "In a real source trail, choose Check local access. Compare each agent’s ID, profile and group permissions.",
    dirty
      ? "These changes are a preview. Save reader limits to apply them in this exercise."
      : limits.project
        ? "Sam’s project agent is blocked. Clear Project and check Personal, then save."
        : limits.personal
          ? "South has blocked Personal. Project can ask, but North still needs to share the budget. This limit does not hide agents or block messages."
          : "North chooses what to share. South decides which of its own agents to restrict. A limit affects live lookups, not saved copies.",
    department
      ? "Finance includes payroll and future topics. Clear Finance and choose just the training budget."
      : budget
        ? "Sam’s project agent can look up eligible budget records. The personal agent is still blocked. Read alone adds nothing to a backup."
        : "A domain is a group of memories. Choose the smallest group you need.",
    accept
      ? "Continue to save a sample copy on South. North still owns the original. South cannot change it."
      : offer
        ? "Copy includes Read. South can look up the record, but has not saved it yet."
        : "Read alone allows live lookup. Only North can offer Copy.",
    stop
      ? "The copy offer ended. South can still read the budget through Training desk. Check the owner’s rule next."
      : "Clearing Copy alone would still allow live lookup.",
    ownerRead
      ? scheduleRead
        ? "South can read both topics through Training desk. The schedule also has its own rule."
        : "Both topics are still readable through Training desk. Restore the schedule rule before stopping the agent rule."
      : scheduleRead
        ? "South can still read the schedule, but can’t look up the budget anymore. The saved copy stays on South."
        : "South can’t look up either topic. Turn the schedule rule back on.",
    !savedCopy
      ? "South won’t save new copies unless it chooses Save here again. Its existing copy stays on South."
      : copyDraft
        ? "No new copies arrive now. If North offers Copy again, South can start saving copies automatically."
        : "This change is not saved yet. Choose Save copy choices to stop future copies.",
    answer === "copy"
      ? "South can back up its saved copy. Ending sharing cannot erase that copy or earlier backups. Import won’t turn the copy into South’s original."
      : answer
        ? "Look at what South saved before sharing stopped. North still owns the original."
        : "",
  ][i];
  const check = (label, checked, change, disabled = false, description) =>
    html`<label>
      <input
        type="checkbox"
        checked=${checked}
        aria-describedby=${description}
        disabled=${disabled}
        onChange=${(e) => change(e.target.checked)}
      />
      ${label}
    </label>`;
  return html`<${PracticeFrame}
    titleText="Sharing"
    steps=${sharingSteps}
    feedbackRef=${feedbackRef}
    i=${i}
    step=${(next) => {
      if (i === 3 && next === 4) {
        saveCopy(accept);
        editCopy(accept);
      }
      step(next);
    }}
    ok=${ready}
    feedback=${feedback}
    finish=${finish}
  >
    <div class="mx-sharing-sample">
      <small>${i === 0 ? "North · Sample agents" : "North → South · Sample networks"}</small>
      ${i === 0 && html`<h3>Check local access</h3>
        <p>Training budget · Confidential</p>
        <p>Both agents are Members with Confidential clearance.
          Their Finance group allows Read and Write.</p>
        <div class="mx-case-choices">
          ${[["review", "Iris · Review · N14"], ["notes", "Iris · Notes · N27"]].map(
            ([id, name]) => html`<button aria-pressed=${writer === id}
              onClick=${() => setWriter(id)}>${name}</button>`,
          )}
        </div>
        ${writer && html`<p><strong>Read allowed</strong> · ${writer === "notes" ? "Standard" : "Read-only"} profile</p>
          <${TopicChanges} access=${{
            topic: "Training budget",
            write: writer === "notes" ? "allowed" : "foreign_write_restricted",
            modify: writer === "notes" ? "missing_write_grant" : "foreign_write_restricted",
          }} />`}`}
      ${i === 1 && html`<h3>South · Who can read from North?</h3>
        <p>Training budget · Live lookups</p>
        ${[["personal", "Sam · Personal · S12"], ["project", "Sam · Project · S34"]].map(
          ([id, name]) => html`<div class="mx-sample-reader">
            ${check("Block " + name, draft[id], (value) => editLimits({ ...draft, [id]: value }), false, "mx-limit-" + id)}
            <small id=${"mx-limit-" + id}>
              Saved: ${limits[id] ? "Blocked" : "No local block"}
              ${limits[id] !== draft[id] && html`<strong> · After saving: ${draft[id] ? "Blocked" : "No local block"}</strong>`}
            </small>
          </div>`,
        )}
        <div class="mx-case-choices">
          <button disabled=${!dirty} onClick=${() => applyLimits(true)}>Save reader limits</button>
          <button disabled=${!dirty} onClick=${() => applyLimits(false)}>Discard edits</button>
        </div>`}
      ${
        i === 2 &&
        html`<h3>North · What I share</h3>
          ${check("Read all of Finance", department, setDepartment)}
          ${check("Read training budget", budget, setBudget)}
          <h3>What South can look up</h3>
          <ul>
            <li>Training budget: ${department || budget ? "Read" : "Off"}</li>
            <li>Payroll: ${department ? "Read through Finance" : "Off"}</li>
          </ul>
          <small>South’s block for Personal covers the training budget. It won’t protect payroll if you share all of Finance.</small>`
      }
      ${
        i === 3 &&
        html`<h3>North · What I share</h3>
          <p>Training budget · Read</p>
          ${check("Offer Copy", offer, (value) => {
            setOffer(value);
            if (!value) setAccept(false);
          })}
          <h3>South · What I receive</h3>
          ${check("Save here", accept, setAccept, !offer)}`
      }
      ${
        i === 4 &&
        html`<h3>North · Training budget</h3>
          ${check("Read", !stop, (value) => setStop(!value))}
          <p>Copy offer: ${stop ? "Off" : "On"}</p>
          <p>South can read the budget through ${stop ? "Training desk" : "the topic and Training desk"}.</p>`
      }
      ${
        i === 5 &&
        html`<h3>North · Sharing rules</h3>
          ${check("Share both topics through Training desk", ownerRead, setOwnerRead)}
          ${check("Share the course schedule separately", scheduleRead, setScheduleRead)}
          <h3>South · Connected</h3>
          <ul>
            <li>Training budget: ${ownerRead ? "Read" : "Off"}</li>
            <li>Course schedule: ${ownerRead || scheduleRead ? "Read" : "Off"}</li>
          </ul>`
      }
      ${
        i === 6 &&
        html`<h3>South · What I receive</h3>
          <p>Training budget · Copy no longer offered</p>
          ${savedCopy ? html`<div class="mx-sample-reader">
            ${check("Save here", copyDraft, editCopy, false, "mx-copy-choice")}
            <small id="mx-copy-choice">Saved: Save here
              ${!copyDraft && html`<strong> · After saving: Off</strong>`}
            </small>
          </div>
          <div class="mx-case-choices">
            <button disabled=${copyDraft} onClick=${() => applyCopy(true)}>Save copy choices</button>
            <button disabled=${copyDraft} onClick=${() => applyCopy(false)}>Discard changes</button>
          </div>` : html`<p>Save here: Off</p>`}`
      }
      ${
        i === 7 &&
        html`<h3>South · After sharing stops</h3>
          <div class="mx-case-choices">
            ${[
              ["none", "Nothing from North"],
              ["copy", "The copy already saved"],
              ["all", "All future budget records"],
            ].map(
              ([key, label]) =>
                html`<button
                  aria-pressed=${answer === key}
                  onClick=${() => setAnswer(key)}
                >
                  ${label}
                </button>`,
            )}
          </div>`
      }
    </div>
  <//>`;
}
