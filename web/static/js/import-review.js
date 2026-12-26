import { watchEvidence } from "./memory-evidence.js?v=1";
import { checkTrail } from "./memory-lineage.js?v=3";
import { fetchLineage } from "./api.js?v=1";
// Guidance before preview, based on names only. Not a content check.
export function importFileError(files) {
  const file = files?.length === 1 && files[0];
  if (
    file &&
    /(?:[.](?:key|vault)|^sage-secrets(?: [0-9]+)?[.]zip)$/i.test(file.name)
  )
    return "Keep local Secrets and key files out of Import. See Settings → Maintenance for separate backup instructions.";
  if (
    file &&
    /(?:[.](?:tar[.]gz|tgz)(?:[.]manifest[.]json)?|^sage-backup-manifest[.]json)$/i.test(
      file.name,
    )
  )
    return "This looks like a full backup or its file list. Keep it private. To restore memories here, choose the .jsonl file from Settings → Maintenance.";
  if (
    !file ||
    !/[.](zip|jsonl?|md|txt)$/i.test(file.name) ||
    !file.size ||
    file.size >= 100 * 1024 * 1024
  )
    return "Choose one nonempty ZIP, JSON, JSONL, Markdown or text file under 100 MB.";
  return null;
}

const { useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;
const guides = [
  [
    "ChatGPT",
    "Settings → Data Controls → Export Data. Choose the ZIP archive.",
  ],
  ["Claude.ai", "Settings → Privacy → Export Data. Choose the JSON export."],
  ["Gemini", "Google Takeout → My Activity → Gemini Apps. Choose JSON."],
  ["Grok", "From accounts.x.ai/data, choose prod-grok-backend.json."],
  [
    "Claude Code",
    "Choose a session JSONL from ~/.claude/projects/ or a MEMORY.md file.",
  ],
  [
    "Any AI / API",
    "Choose JSON or JSONL with role and content fields, including OpenAI, Mistral and DeepSeek.",
  ],
  ["SAGE Backup", "Choose a JSONL memory backup from Settings → Maintenance."],
];
const count = (n) => Number.isSafeInteger(n) && n >= 0;
const text = (s) => typeof s === "string" && s.trim().length > 0;
const warnings = (d) =>
  d.errors == null || (Array.isArray(d.errors) && d.errors.every(text));
export function validRestore(d) {
  if (d.source !== "sage-backup" || d.restore === undefined) return true;
  if (!d.restore) return false;
  const {
    facts,
    inferences,
    observations,
    tasks_as_observations: tasks,
  } = d.restore;
  return (
    [facts, inferences, observations, tasks].every(count) &&
    facts + inferences + observations === d.total &&
    tasks <= observations
  );
}

export function RestoreSummary({ review }) {
  const stats = review.restore;
  const tasks = stats?.tasks_as_observations;
  const types = stats && [
    ["Facts", stats.facts],
    ["Inferences", stats.inferences],
    ["Observations", stats.observations],
  ];
  return html`<div class="restore-summary">
    <strong>What will be submitted</strong>
    ${
      stats
        ? html`<dl>
            ${types.map(
              ([label, n]) =>
                html`<div>
                  <dt>${label}</dt>
                  <dd>${n.toLocaleString()}</dd>
                </div>`,
            )}
          </dl>`
        : html`<p>
            Facts and inferences keep their type. Other entries are submitted as
            observations.
          </p>`
    }
    ${tasks > 0 && html`<p><strong>${tasks === 1 ? "1 task becomes an observation." : tasks.toLocaleString() + " tasks become observations."}</strong> These count toward the observations above. Board status, ownership and handoffs won’t transfer. Keep the original node for assignment notices and message history.</p>`}
    <p>
      The importing account submits new records for review. The original
      authorship and vote history don’t transfer. Forgotten memories stay
      forgotten.
    </p>
    <p>
      Connections, groups, access rules, credentials and settings are excluded.
    </p>
  </div>`;
}
export function reviewable(d, { allowLegacy = false } = {}) {
  return (
    text(d?.import_id) &&
    (text(d.progress_id) || (allowLegacy && d.progress_id === undefined)) &&
    d.import_id !== d.progress_id &&
    text(d.source) &&
    count(d.total) &&
    validRestore(d) &&
    warnings(d) &&
    Array.isArray(d.previews) &&
    d.previews.length === Math.min(10, d.total) &&
    d.previews.every((p) => typeof p.domain === "string" && text(p.content))
  );
}
function matches(d, review) {
  return (
    d != null &&
    d.progress_id === review.progress_id &&
    count(d.imported) &&
    count(d.skipped) &&
    d.imported + d.skipped <= review.total
  );
}
export function importProgress(d, review, previous) {
  if (
    !review.progress_id ||
    !matches(d, review) ||
    d.total !== review.total ||
    !["processing", "complete"].includes(d.phase) ||
    (previous && (d.imported < previous.imported || d.skipped < previous.skipped))
  ) return previous;
  return {
    imported: d.imported, skipped: d.skipped,
    current: d.imported + d.skipped, total: review.total,
  };
}

// A submission can reach a block while the memory still needs a vote.
// Never infer a verdict from a progress event or a missing breakdown.
function receiptRows(d) {
  if (!Object.hasOwn(d, "outcomes")) return null;
  const { local, proposed, committed, other, rejected, unknown } = d.outcomes;
  if (
    ![local, proposed, committed, other, rejected, unknown].every(count) ||
    local + proposed + committed + other !== d.imported ||
    rejected + unknown > d.skipped
  )
    throw Error();
  return [
    [committed, "Committed"],
    [proposed, "Awaiting a vote"],
    [local, "Saved locally · consensus not verified"],
    [other, "Other status · check the library"],
    [rejected, "Submission rejected"],
    [unknown, "Outcome unknown"],
    [d.skipped - rejected - unknown, "Skipped or not attempted"],
  ].filter(([n]) => n > 0);
}
function RestoredObservation({ link, sse, trigger }) {
  const [record, show] = useState(null);
  const [attempt, retry] = useState(0);
  useLayoutEffect(() => {
    const target = { id: link.observation_id, hash: link.content_hash };
    return watchEvidence(
      sse,
      async (signal) => {
        const data = checkTrail(await fetchLineage(target.id, signal), target);
        if (data.local_task || data.copy_origin || !text(data.record.content))
          throw Error("Unexpected restore");
        return data.record;
      },
      show,
      () => show(false),
    );
  }, [attempt, link, sse]);
  return html`<div class="mi-observation" aria-live="polite">
    ${
      record === null
        ? "Checking this memory…"
        : record === false
          ? html`<p>
                Couldn’t verify this memory. It may still be awaiting a vote, or
                access may have changed. Check again before repeating the
                import.
              </p>
              <button
                onClick=${() => {
                  trigger.current?.focus();
                  show(null);
                  retry(attempt + 1);
                }}
              >
                Check again
              </button>`
          : html`<strong
                >${record.status === "committed" ? "Committed" : "Challenged"} ·
                ${record.domain}</strong
              >
              <p>${record.content}</p>
              <small
                >Saved as an observation. This does not create a task on this
                board.</small
              >`
    }
  </div>`;
}

// The More button moves below the scroller or disappears. A stable ref
// focuses the first added item once, not on subsequent progress renders.
function revealImportItem(item) {
  if (!item) return;
  item.tabIndex = -1;
  item.focus();
}
export function importPageStart(index, limit, size) {
  return index > 0 && index === limit - size ? revealImportItem : null;
}

function TaskReceipt({ result, sse }) {
  const links = result.task_restores;
  const [limit, show] = useState(20);
  const [selected, select] = useState(null);
  const trigger = useRef();
  if (!links || result.source !== "sage-backup") return null;
  const ids = new Set();
  if (
    !Array.isArray(links) ||
    !links.length ||
    !count(result.reviewedTasks) ||
    links.length >
      Math.min(result.imported, result.reviewedTasks) ||
    links.length + result.skipped < result.reviewedTasks ||
    !links.every((link) => {
      if (
        !text(link?.observation_id) ||
        !/^[a-f0-9]{32}$/.test(link.observation_id) ||
        ids.has(link.observation_id) ||
        (link.file_id !== undefined &&
          (!text(link.file_id) ||
            !/^[a-zA-Z0-9_.:-]{1,128}$/.test(link.file_id)))
      )
        return false;
      ids.add(link.observation_id);
      return true;
    })
  )
    return html`<p role="alert">
      Couldn’t verify the task ID list. Check the library before retrying.
    </p>`;
  return html`<details
    class="mi-task-ids"
    onToggle=${(e) => {
      if (!e.currentTarget.open) select(null);
    }}
  >
    <summary tabIndex="0">Restored task IDs (${links.length.toLocaleString()})</summary>
    <p>
      These tasks were submitted as observations. Check the original node for
      handoffs and messages. IDs from the file are unverified.
    </p>
    <p>Copy any pairs you need before closing this receipt.</p>
    ${links.slice(0, limit).map(
      (link, i) =>
        html`<div key=${link.observation_id} ref=${importPageStart(i, limit, 20)}>
          <dl>
            <dt>Task in file</dt>
            <dd>${link.file_id || "ID unavailable"}</dd>
            <dt>New observation</dt>
            <dd>${link.observation_id}</dd>
          </dl>
          ${
            typeof link.content_hash === "string" &&
            /^[a-f0-9]{64}$/.test(link.content_hash) &&
            html`
              <button tabIndex="0"
                aria-expanded=${selected === link}
                onClick=${(event) => {
                  trigger.current = event.currentTarget;
                  select(selected === link ? null : link);
                }}
              >
                ${(selected === link ? "Hide restored memory " : "Check restored memory ") + (i + 1)}
              </button>
              ${selected === link && html`<${RestoredObservation} link=${link} sse=${sse} trigger=${trigger} />`}
            `
          }
        </div>`,
    )}
    ${links.length > limit && html`<button tabIndex="0" onClick=${() => show(limit + 20)}>Show more task IDs</button>`}
  </details>`;
}
// Completion events are hints. Only the matching confirmation response can
// describe the outcome, including submissions still waiting for a vote.
export function importReceipt(d, review) {
  if (
    d?.error ||
    !matches(d, review) ||
    d.source !== review.source ||
    !warnings(d) ||
    d.imported + d.skipped !== review.total
  ) throw Error("Invalid import receipt");
  // Submission failures are appended after the preview notes. Show the
  // reason a batch stopped before paginating potentially hundreds of warnings.
  const errors = d.skipped && d.errors ? [...d.errors].reverse() : d.errors;
  return { ...d, errors, rows: receiptRows(d), reviewedTasks: review.restore?.tasks_as_observations };
}
export function ImportReceipt({ result, sse }) {
  return html`<${SubmissionSummary} result=${result} />
    <${TaskReceipt} result=${result} sse=${sse} />`;
}
function SubmissionSummary({ result }) {
  if (!result.rows)
    return html`<p role="status">
        ${result.imported} imported · ${result.skipped} skipped
      </p>
      <p>Memory status unavailable. Check the library before retrying.</p>`;
  const { unknown, proposed } = result.outcomes;
  return html`<div class="mi-receipt" role="status">
    <p>Status at submission</p>
    <ul>
      ${result.rows.map(([n, label]) => html`<li><span>${label}</span><strong>${n.toLocaleString()}</strong></li>`)}
    </ul>
    ${proposed > 0 && html`<p>Votes can change these results. A repeat may be rejected if the same content is already on record.</p>`}
    ${unknown > 0 && html`<p role="alert">Some submissions may have gone through. Check the library before importing again.</p>`}
  </div>`;
}
const uncertain =
  "Import outcome unknown. Some memories may already have been added. Check the library before importing this file again.";
const denied =
  "You don’t have permission to import. Check your access before starting again.";
const blank = { stage: "choose" };
export function ImportReview({ sse, close, legacy }) {
  const dialog = useRef(),
    input = useRef(),
    request = useRef();
  const [view, set] = useState(blank);
  const [limit, show] = useState(50);
  const { stage, name, review, result, error, progress } = view;
  const waiting = stage === "sending",
    backup = review?.source === "sage-backup";
  const title = {
    choose: "Import memories",
    selected: "Check file",
    reading: "Reading file…",
    review: backup ? "Review restore" : "Review import",
    sending: backup ? "Restoring memories" : "Importing memories",
    done:
      result?.skipped || result?.errors?.length
        ? "Check import results"
        : "Import results",
    failed: "Import needs attention",
  }[stage];
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    const off = ["access", "forget", "recovery"].map((k) =>
      sse?.on(k, () => {
        request.current?.abort();
        close();
      }),
    );
    off.push(
      sse?.on("import", (event) => {
        const d = event?.data ?? event;
        set((v) => {
          if (v.stage !== "sending") return v;
          const progress = importProgress(d, v.review, v.progress);
          return progress === v.progress ? v : { ...v, progress };
        });
      }),
    );
    return () => {
      request.current?.abort();
      off.forEach((fn) => fn?.());
      el.close();
    };
  }, [sse]);
  useLayoutEffect(() => {
    show(50);
    dialog.current.scrollTop = 0;
    dialog.current
      .querySelector(stage === "choose" ? ".mi-pick" : "h2")
      .focus({ preventScroll: true });
  }, [stage]);
  function reset() {
    request.current?.abort();
    request.current = null;
    set(blank);
  }
  function select(files) {
    if (request.current && !request.current.signal.aborted) return;
    const error = importFileError(files);
    if (error) return set({ ...blank, error });
    const file = files[0];
    set({ stage: "selected", file, name: file.name });
  }
  async function preview() {
    if (stage !== "selected" || request.current) return;
    const file = view.file;
    const ctrl = (request.current = new AbortController());
    set({ stage: "reading", name: file.name });
    const body = new FormData();
    body.append("file", file);
    try {
      const res = await fetch("/v1/dashboard/import/preview", {
        method: "POST",
        body,
        signal: ctrl.signal,
      });
      const d = await res.json().catch(() => null);
      if (ctrl.signal.aborted) return;
      if (!res.ok || !d || d.error || !reviewable(d) || !d.total) {
        let error =
          "Couldn’t read a valid preview. Check the file format and connection.";
        if ([401, 403].includes(res.status)) error = denied;
        else if (res.status === 422 && text(d?.message))
          error = [d.message, d.suggestion].filter(text).join(" ");
        else if (res.status === 400 && text(d?.error)) error = d.error;
        else if (d?.total === 0) error = "No memories were found in this file.";
        set({ stage: "failed", error });
        return;
      }
      set({ stage: "review", name: file.name, review: d });
    } catch {
      if (!ctrl.signal.aborted)
        set({
          stage: "failed",
          error:
            "Couldn’t load a preview. Check your connection and choose the file again.",
        });
    } finally {
      if (request.current === ctrl) request.current = null;
    }
  }
  async function submitReview() {
    if (stage !== "review" || request.current) return;
    const ctrl = (request.current = new AbortController());
    set({ stage: "sending", name, review });
    try {
      const res = await fetch("/v1/dashboard/import/confirm", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ import_id: review.import_id }),
        signal: ctrl.signal,
      });
      const d = await res.json().catch(() => null);
      if (ctrl.signal.aborted) return;
      if ([404, 410].includes(res.status))
        set({
          stage: "failed",
          error:
            "Preview expired or already used. Check the library before choosing the file again.",
        });
      else if ([401, 403].includes(res.status))
        set({ stage: "failed", error: denied });
      else if (!res.ok) throw Error();
      else
        set({
          stage: "done",
          name,
          review,
          result: importReceipt(d, review),
        });
    } catch {
      if (!ctrl.signal.aborted) set({ stage: "failed", error: uncertain });
    }
  }
  const issues = (result || review)?.errors;
  const total = review?.total;
  return html`<dialog
    class="mx-health mx-import"
    ref=${dialog}
    aria-labelledby="mi-title"
    onCancel=${(e) => {
      e.preventDefault();
      if (!waiting) close();
    }}
  >
    <header>
      <h2 id="mi-title" tabindex="-1">${title}</h2>
      ${!waiting && html`<button onClick=${close}>Close</button>`}
    </header>
    <div class="mi-body">
      ${name && html`<strong>${name}</strong>`}
      ${error && html`<p role="alert">${error}</p>`}
      ${
        stage === "choose" &&
        html`
          <input
            hidden
            ref=${input}
            type="file"
            accept=".zip,.json,.jsonl,.md,.txt"
            onChange=${(e) => {
              const files = Array.from(e.target.files);
              e.target.value = "";
              if (files.length) select(files);
            }}
          />
          <button
            class="mi-pick"
            onClick=${() => input.current.click()}
            onDragOver=${(e) => e.preventDefault()}
            onDrop=${(e) => {
              e.preventDefault();
              select(e.dataTransfer.files);
            }}
          >
            <strong>Choose a file or drop it here</strong>
            <small>ZIP, JSON, JSONL, Markdown or text · Under 100 MB</small>
          </button>
          <p>
            Review a conversation export or choose the .jsonl memory backup from
            Settings → Maintenance. Keep full backups and local Secrets out of
            Import.
          </p>
          <details>
            <summary>Where to find your export</summary>
            <dl>
              ${guides.map(
                ([k, v]) =>
                  html`<dt>${k}</dt>
                    <dd>${v}</dd>`,
              )}
            </dl>
          </details>
        `
      }
      ${stage === "selected" && html`<p>${view.file.size.toLocaleString()} bytes · Preview sends this file to your SAGE node. Nothing is added until you confirm.</p>`}
      ${stage === "reading" && html`<p role="status">Preparing a preview. No memories added.</p>`}
      ${
        stage === "review" &&
        html`
          <p>
            ${backup ? "SAGE Backup" : review.source} · Showing
            ${review.previews.length} of ${total} · Preview valid for 10 minutes
          </p>
          ${backup && html`<${RestoreSummary} review=${review} />`}
          <p>
            Each memory gets a new ID. Importing the same file again can create
            duplicates.
          </p>
          <ol>
            ${review.previews.map((p) => html`<li><small>${p.domain || "No domain"}</small>${p.content}</li>`)}
          </ol>
        `
      }
      ${
        waiting &&
        html` <progress
            aria-label="Memories processed"
            max=${total}
            value=${progress ? progress.imported + progress.skipped : undefined}
          ></progress>
          <p role="status">
            ${progress ? progress.imported + progress.skipped + " of " + total + " processed. " : ""}Waiting
            for the final response.
          </p>
          <p>Leaving this view won’t undo submitted memories.</p>`
      }
      ${result && html`<${ImportReceipt} result=${result} sse=${sse} />`}
      ${
        !waiting &&
        issues?.length > 0 &&
        html`<details open>
          <summary>Review notes (${issues.length})</summary>
          ${issues.slice(0, limit).map((note, i) => html`<p ref=${importPageStart(i, limit, 50)}>${note}</p>`)}
          ${issues.length > limit && html`<button tabIndex="0" onClick=${() => show(limit + 50)}>Show more notes</button>`}
        </details>`
      }
    </div>
    <footer>
      ${
        stage === "choose"
          ? html`<button onClick=${legacy}>Open classic Import</button>`
          : waiting
            ? html`<button
                onClick=${() => {
                  request.current.abort();
                  set({ stage: "failed", error: uncertain });
                }}
              >
                Stop waiting
              </button>`
            : html`<button onClick=${reset}>
                ${stage === "reading" ? "Cancel preview" : "Choose another file"}
              </button>`
      }
      ${stage === "selected" && html`<button class="mi-confirm" onClick=${preview}>Preview file</button>`}
      ${stage === "review" && html`<button class="mi-confirm" onClick=${submitReview}>${backup ? "Restore" : "Import"} ${total} ${total === 1 ? "memory" : "memories"}</button>`}
    </footer>
  </dialog>`;
}
