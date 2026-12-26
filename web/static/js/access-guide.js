export const classifications = [
  "Public", "Internal", "Confidential", "Secret", "Top Secret",
];

export function AccessGuide() {
  const html = window.html;
  return html`<details class="access-guide">
    <summary>How access works</summary>
    <h4>Who is asking?</h4>
    <p>Each tool or project can have its own agent ID. Check the ID, even if
      two agents have the same name. Member, Manager and Admin are roles on
      this network. A role alone does not tell you who can read a memory.</p>
    <h4>What can they do here?</h4>
    <p>Read lets an agent view records. Write lets it add records. Modify lets it
      change existing records. A domain is a topic. Check the agent’s profile,
      home topic, individual permissions and groups. A read-only profile still blocks changes.</p>
    <h4>Which memories qualify?</h4>
    <p>A memory has a classification. An agent has clearance. The levels,
      from lowest to highest, are:</p>
    <ol start="0">
      <li>Public — lowest sensitivity. This does not publish a memory.</li>
      <li>Internal — for routine work.</li>
      <li>Confidential — for limited audiences.</li>
      <li>Secret — for highly sensitive work.</li>
      <li>Top Secret — highest sensitivity.</li>
    </ol>
    <p>For example, Confidential clearance normally covers levels 0–2
      in permitted domains. It does not open every department’s records.
      For a specific local decision, use View source trail → Check local access.</p>
    <h4>What crosses networks?</h4>
    <p>Private means keeping information here. It is not a sixth level.
      Showing an agent lets others find it, not read its memories.
      The other network chooses which of its agents can look things up.</p>
    <p><strong>Read</strong> lets them look up memories without adding them to
      their SAGE backup. <strong>Copy</strong> also lets them save copies if
      they choose <strong>Save here</strong>. They can back up those copies
      and keep them after sharing stops. You own the originals. Neither
      choice lets them change your originals.</p>
    <p>For a partner project, share only the project domain. Sharing the
      department above it includes other projects and future subdomains.
      A topic can also be shared through the agent that owns it. Turning off one rule can leave another in place. Try Quick tour → Practice sharing safely to see how this works with sample data.</p>
  </details>`;
}

const topicDenials = new Map([
  ["missing_write_grant", "No matching permission for this action."],
  ["foreign_write_restricted", "The agent’s profile limits changes here."],
  ["shared_write_restricted", "The agent’s profile limits changes in shared topics."],
  ["domain_claim_restricted", "This topic has no owner and the agent can’t take this action."],
  ["principal_pending_review", "This agent needs approval."],
  ["no_owned_home_domain", "The agent needs a valid home topic."],
  ["manager_scope_denied", "This topic is outside the manager’s approved scope for this action."],
]);

export function validTopicAction(code) {
  return code === "allowed" || code === "unavailable" || topicDenials.has(code);
}

export function topicActionLabel(code) {
  return code === "allowed" ? "Allowed" : topicDenials.has(code) ? "Not allowed" : "Not verified";
}

export function TopicReasons({ access }) {
  const html = window.html;
  if (!access) return html`<small>Write and Modify weren’t checked by this SAGE.</small>`;
  const { write, modify } = access;
  return [...new Set([write, modify])].filter(code => code !== "allowed").map(code =>
    html`<small>${write === modify ? "Write and Modify" : code === write ? "Write" : "Modify"}: ${topicDenials.get(code) || "SAGE couldn’t verify this permission."}</small>`,
  );
}

export function TopicChanges({ access, copy }) {
  const html = window.html;
  if (!access) return html`<small>Write and Modify weren’t checked by this SAGE.</small>`;
  const { topic, write, modify } = access;
  return html`<section class="mx-topic-actions" aria-label="Local topic permissions">
    <h4>On this SAGE · ${topic}</h4>
    ${[["Write", "Add new memories", write], ["Modify", "Change existing memories", modify]].map(
      ([verb, meaning, code]) => html`<div>
        <span>${verb} · ${meaning}</span>
        <strong>${topicActionLabel(code)}</strong>
      </div>`,
    )}
    <${TopicReasons} access=${access} />
    <small>These are topic permissions. SAGE checks the individual memory and action before accepting a change.
      ${copy ? "Local permissions never change the original on the other network." : ""}</small>
  </section>`;
}
