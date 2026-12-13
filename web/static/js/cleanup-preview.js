const html = window.html;
const count = (n) => Number.isSafeInteger(n) && n >= 0;
export function validatePreview(data) {
  const { eligible, checked, skipped, reasons } = data;
  if (
    data.state !== "preview" ||
    data.dry_run !== true ||
    data.complete !== true ||
    data.error ||
    ![eligible, checked, skipped].every(count) ||
    eligible + skipped > checked
  )
    throw Error("The node did not return a complete preview. Scan again.");
  // Older nodes return totals only. Never invent an allocation for them.
  if (reasons !== undefined) {
    const parts = [
      reasons?.expired_observations,
      reasons?.expired_sessions,
      reasons?.low_confidence,
    ];
    if (!parts.every(count) || parts.reduce((a, b) => a + b, 0) !== eligible)
      throw Error("The preview counts disagree. Scan again.");
  }
  return data;
}
export function CleanupPreview({ preview, config }) {
  const { reasons, checked, eligible, skipped } = preview;
  const at = Date.parse(preview.started_at);
  const days = (n) => n + (n === 1 ? " day" : " days");
  const threshold = Number((100 * config.stale_threshold).toFixed(6));
  const summary = `${eligible.toLocaleString()} eligible out of ${checked.toLocaleString()} scanned`;
  const rows = reasons && [
    [
      "Expired observations · " + days(config.observation_ttl_days),
      reasons.expired_observations,
    ],
    [
      "Expired session context · " + days(config.session_ttl_days),
      reasons.expired_sessions,
    ],
    [`Other records below ${threshold}% confidence`, reasons.low_confidence],
  ];
  return html`<div class="cleanup-preview" role="status">
    <strong>${summary}</strong>
    <p>
      ${skipped.toLocaleString()} skipped because they couldn’t be verified.
    </p>
    ${
      rows
        ? html`<ul>
            ${rows.map(([label, n]) => html`<li><span>${label}</span><b>${n.toLocaleString()}</b></li>`)}
          </ul>`
        : html`<p>This node only reports totals.</p>`
    }
    <p>
      ${Number.isFinite(at) ? "Scan started " + new Date(at).toLocaleString() + ". " : ""}No
      changes made by this preview. A cleanup checks eligibility again before
      submission.
    </p>
  </div>`;
}

export function CleanupResult({ run }) {
  const { state, automatic, rules, confirmation_pending: pending } = run;
  const label =
    automatic === true
      ? "Automatic cleanup"
      : automatic === false
        ? "Manual cleanup"
        : "Cleanup";
  const time = (value) =>
    Number.isFinite(Date.parse(value))
      ? new Date(value).toLocaleString()
      : null;
  const start = time(run.started_at),
    end = time(run.finished_at);
  const phase =
    {
      queued: "Queued",
      scanning: "Scanning inventory",
      running: "In progress",
      completed: "Completed",
      cancelled: "Cancelled",
      failed: "Failed",
      confirmation_pending: "Awaiting confirmation",
    }[state] || "Status unavailable";
  const waiting = pending || state === "confirmation_pending";
  const totals = [
    run.checked,
    run.eligible,
    run.submitted,
    run.deprecated,
    run.challenged,
    run.unchanged,
    run.skipped,
  ];
  const detail =
    rules &&
    [
      rules.observation_ttl_days,
      rules.session_ttl_days,
      rules.stale_threshold,
    ].every(Number.isFinite)
      ? `Rules used: ${rules.observation_ttl_days} d for observations, ${rules.session_ttl_days} d for session context, below ${Number((rules.stale_threshold * 100).toFixed(6))}% confidence.`
      : null;
  return html`<div class="cleanup-result" role="status">
    <strong>${label} · ${phase}</strong>
    ${start && html`<p>${"Started " + start + (end ? " · Ended " + end : "")}</p>`}
    ${detail && html`<p>${detail}</p>`}
    ${
      state === "queued" || state === "scanning"
        ? html`<p>The full scan is pending. Totals aren’t available yet.</p>`
        : totals.every(count)
          ? html`<p>
                ${`${run.checked} scanned · ${run.eligible} eligible · ${run.skipped} skipped`}
              </p>
              <p>
                ${`${run.submitted} confirmed submission${run.submitted === 1 ? "" : "s"} · ${run.deprecated} observed retired · ${run.challenged} observed challenged · ${run.unchanged} unchanged`}
              </p>`
          : html`<p>Totals unavailable.</p>`
    }
    ${waiting && html`<p>Waiting for a confirmed outcome. Don’t submit another run.</p>`}
    ${run.challenged > 0 && html`<p>Challenged memories may need more votes. These counts reflect the outcome observed during this run.</p>`}
    ${run.error && html`<p>${run.error}</p>`}
  </div>`;
}
