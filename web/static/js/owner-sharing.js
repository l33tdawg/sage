import { classifications } from "./access-guide.js";
import { fedAgentExportSet } from "./api.js?v=4";
import { ownerScope } from "./memory-domains.js?v=5";
import { ExplorerLock, watchEvidence } from "./memory-evidence.js?v=1";

const { useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;

export function OwnerSharing({ target, close, confirmAction }) {
  const [scope, show] = useState(null);
  const [phase, setPhase] = useState("loading");
  const watch = useRef();
  const heading = useRef();
  const pending = useRef(false);
  useLayoutEffect(() => {
    const controller = new AbortController();
    const invalidate = () => {
      controller.abort();
      show(null);
      setPhase("changed");
    };
    const stop = watchEvidence(null, (signal) => ownerScope(target, signal),
      (data) => {
        show(data);
        setPhase("ready");
      }, invalidate);
    watch.current = { controller, stop, invalidate };
    return () => {
      controller.abort();
      stop();
    };
  }, [target]);

  async function pause() {
    if (pending.current || phase !== "ready") return;
    pending.current = true;
    const { controller, stop, invalidate } = watch.current;
    const { signal } = controller;
    const { id, owner, level, revision } = target;
    let sent = false;
    try {
      const accepted = await confirmAction(
        `This stops Read through ${scope.rule.name || owner} for ${scope.name} (${id}). It applies to all topics shared through this agent. The networks stay connected. Separate topic and group rules remain. Copies already saved stay with the other network.`,
        {
          title: "Stop sharing through this agent?",
          acknowledgement: `I understand this affects the whole agent rule, not just ${target.topic}.`,
          confirmLabel: "Stop owner sharing",
          tone: "danger",
        },
      );
      if (!accepted || signal.aborted) return;
      setPhase("checking");
      heading.current?.focus();
      const fresh = await ownerScope(target, signal);
      if (signal.aborted) return;
      if (JSON.stringify(fresh) !== JSON.stringify(scope)) return invalidate();
      stop();
      sent = true;
      setPhase("saving");
      const response = await fedAgentExportSet(id, {
        agent_id: owner,
        state: "paused",
        expected_revision: revision,
        max_classification: level,
        domain_exclusions: scope.exclusions,
      });
      const saved = response?.export;
      if (response?.remote_chain_id !== id || saved?.remote_chain_id !== id ||
          saved.local_agent_id !== owner || saved.peer_agent_id !== target.operator ||
          saved.state !== "paused" || saved.revision !== revision + 1)
        throw Error("Unconfirmed change");
      setPhase("stopped");
    } catch {
      if (signal.aborted) return;
      stop();
      show(null);
      setPhase(sent ? "unknown" : "changed");
    } finally {
      pending.current = false;
    }
  }

  return html`<div class="wizard-header">
      <button class="btn" onClick=${close}>Return to source trail</button>
      <${ExplorerLock} className="btn" />
    </div>
    <section class="wizard-body mx-owner-review" aria-label="Owner sharing">
      <h2 ref=${heading} tabindex="-1">Sharing through the topic owner</h2>
      ${phase === "loading" && html`<p role="status">Checking the owner and topics…</p>`}
      ${phase === "changed" && html`<p role="alert">The owner, connection or sharing rules changed or couldn’t be verified. Nothing was sent. Return to the source trail and check again.</p>`}
      ${phase === "unknown" && html`<p role="alert">Couldn’t confirm the change. Return to the source trail and check sharing before trying again.</p>`}
      ${phase === "stopped" && html`<p role="status">Owner sharing stopped. The network stays connected. Check the separate topic and group rules before assuming access has ended.</p>`}
      ${scope && phase !== "stopped" && html`
        <p><strong>${scope.rule.name || "Local agent"}</strong> owns <strong>${target.topic}</strong>.
          This rule offers <strong>${scope.name}</strong> Read up to ${classifications[target.level]}.</p>
        <small>Agent ID · ${target.owner}<br />Network ID · ${target.id}</small>
        ${scope.paused && html`<p>Sharing is paused. This saved rule applies when sharing resumes.</p>`}
        <h3>What stopping this rule affects</h3>
        <p>The whole rule stops, including future topics this agent owns. On older connections, messages to this agent may also stop.</p>
        <details open>
          <summary>Known topics owned by this agent (${scope.topics.length})</summary>
          <ul>${scope.topics.map((d) => html`<li>${d}</li>`)}</ul>
        </details>
        ${scope.exclusions.length > 0 && html`<p>Already excluded from this rule: ${scope.exclusions.join(", ")}.</p>`}
        <h3>What stays shared</h3>
        ${scope.remaining.length
          ? html`<p>Separate rules still cover ${target.topic}:</p>
              <ul>${scope.remaining.map((r) => html`<li>${r.domain === "*" ? "All topics" : r.domain} · ${r.copy ? "Read and copy" : "Read only"}</li>`)}</ul>`
          : html`<p>No separate topic rule covers ${target.topic}.</p>`}
        <p>Other topics and groups may have their own rules. Copies already saved won’t be erased.</p>
        <button class="btn btn-danger" disabled=${phase !== "ready"} onClick=${pause}>Stop sharing through this agent…</button>
        ${phase !== "ready" && html`<p role="status">${phase === "checking" ? "Checking for changes…" : "Stopping owner sharing…"}</p>`}
      `}
    </section>`;
}
