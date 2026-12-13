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
