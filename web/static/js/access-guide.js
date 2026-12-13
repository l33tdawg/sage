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
      change existing records. Check the agent’s profile, home domain, direct
      grants and groups. A read-only profile still blocks changes.</p>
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
      Showing an agent enables discovery, not memory access. Share a domain
      for live Read or offer Copy for sync. Neither lets a peer write or
      modify your originals. The receiving operator controls their own readers.</p>
    <p>For a partner project, share only the project domain. Sharing the
      department above it includes other projects and future subdomains.
      A topic can also be shared through the agent that owns it. Turning off one rule can leave another in place. Try Quick tour → Practice sharing safely to see how this works with sample data.</p>
  </details>`;
}
