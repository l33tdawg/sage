import { TaskCardContext, taskSnapshot } from "./memory-evidence.js?v=1";
const { useRef, useState, useLayoutEffect, useContext } = preactHooks;
const html = window.html;

export async function submitTask(content, domain, signal) {
  const response = await fetch("/v1/dashboard/tasks", {
    method: "POST",
    signal,
    redirect: "error",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ content, domain }),
  });
  const data = await response.json().catch(() => null);
  if ([401, 403].includes(response.status)) return { step: "denied" };
  if (
    [400, 413].includes(response.status) ||
    (response.status === 502 && data?.code === "task_not_created")
  )
    return { step: "rejected" };
  if (
    response.status === 503 &&
    (data?.code === "consensus_rpc_unavailable" ||
      data?.error?.startsWith("Not sent:"))
  )
    return { step: "offline" };
  const pending =
    (response.status === 502 && data?.code === "task_commit_unconfirmed") ||
    (response.status === 503 && data?.code === "task_author_unconfirmed");
  if (
    !pending &&
    !(response.status === 201 && data?.task_status === "planned" && !data.error)
  )
    return { step: "unknown" };
  if (
    !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(data.memory_id) ||
    data.domain !== domain ||
    typeof data.submitting_agent !== "string" ||
    !data.submitting_agent.trim()
  )
    return { step: "unknown" };
  return {
    step: "checking",
    record: {
      id: data.memory_id,
      domain,
      agent: data.submitting_agent,
      expectedContent: content.startsWith("[TASK] ")
        ? content
        : "[TASK] " + content,
    },
  };
}

export function CreateTask({ initialDomain, domains, close }) {
  const dialog = useRef();
  const renderCard = useContext(TaskCardContext);
  const [body, write] = useState("");
  const [domain, choose] = useState(initialDomain || "general");
  const [state, set] = useState({ step: "edit" });
  const { step, record } = state;
  const active = useRef();
  const sent = useRef(false);
  const content = body.trim(),
    tag = domain.trim();
  const title = {
    edit: "New task",
    review: "Review task",
    sending: "Submitting task…",
    checking: "Checking task…",
    pending: "Confirmation pending",
    unknown: "Submission unconfirmed",
    denied: "Access denied",
    offline: "Task not sent",
    rejected: "Task not created",
    confirmed: "Task confirmed",
    card: "Task board card",
  }[step];
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    return () => {
      active.current?.abort();
      el.close();
    };
  }, []);
  useLayoutEffect(() => {
    dialog.current.scrollTop = 0;
    dialog.current
      .querySelector(step === "edit" ? "textarea" : "h2")
      .focus({ preventScroll: true });
  }, [step]);
  async function check(target) {
    const c = (active.current = new AbortController());
    const timeout = setTimeout(() => c.abort(), 15000);
    set({ step: "checking", record: target });
    try {
      await taskSnapshot(target, true, c.signal);
      set({ step: "confirmed", record: target });
    } catch (err) {
      set(
        err.status === 401 || err.status === 403
          ? { step: "denied" }
          : { step: "pending", record: target },
      );
    } finally {
      clearTimeout(timeout);
    }
  }
  async function send() {
    if (sent.current || step !== "review") return;
    sent.current = true;
    const c = (active.current = new AbortController());
    const timeout = setTimeout(() => c.abort(), 70000);
    set({ step: "sending" });
    try {
      const result = await submitTask(content, tag, c.signal);
      if (c.signal.aborted) {
        set({ step: "unknown" });
        return;
      }
      if (result.record) await check(result.record);
      else set(result);
    } catch {
      set({ step: "unknown" });
    } finally {
      clearTimeout(timeout);
    }
  }

  function stopWaiting() {
    active.current?.abort();
    set({ step: "unknown" });
  }

  return html`<dialog
    class="mx-evidence mx-create"
    aria-labelledby="mx-create-title"
    ref=${dialog}
    onClose=${close}
    onCancel=${(e) => {
      if (step === "sending") {
        e.preventDefault();
        stopWaiting();
      }
    }}
  >
    <div class="mx-row">
      <h2 id="mx-create-title" tabindex="-1">${title}</h2>
      ${step !== "sending" && html`<button onClick=${() => dialog.current.close()}>${step === "edit" || step === "review" ? "Cancel" : "Close"}</button>`}
    </div>
    ${
      step === "edit" &&
      html` <label
          >Task description<textarea
            rows="5"
            placeholder="What needs to be done?"
            value=${body}
            onInput=${(e) => write(e.target.value)}
          />
        </label>
        <label
          >Domain<input
            list="mx-task-domains"
            value=${domain}
            onInput=${(e) => choose(e.target.value)}
        /></label>
        <datalist id="mx-task-domains">
          ${domains.map((d) => html`<option value=${d} />`)}
        </datalist>
        <small
          >Choose an existing domain or enter a name. The domain determines who
          can access this task.</small
        >
        <button
          class="mx-primary"
          disabled=${!content || !tag}
          onClick=${() => set({ step: "review" })}
        >
          Review task
        </button>`
    }
    ${
      step === "review" &&
      html` <strong>${tag} · Planned</strong>
        <p class="mx-note-body">${content}</p>
        <small
          >This creates an unassigned task. It won’t link the selected memory or
          notify an agent.</small
        >
        <div class="mx-delivery">
          <button onClick=${() => set({ step: "edit" })}>Edit</button
          ><button class="mx-primary" onClick=${send}>Create task</button>
        </div>`
    }
    ${
      step === "sending" &&
      html`<p role="status">
          Waiting for the node to respond. Stopping won’t cancel a submitted
          task.
        </p>
        <button onClick=${stopWaiting}>Stop waiting</button>`
    }
    ${step === "checking" && html`<p role="status">Checking the committed record by ID.</p>`}
    ${step === "unknown" && html`<p role="alert">The task may have been submitted. Check the board before creating another task.</p>`}
    ${step === "denied" && html`<p role="alert">The dashboard denied access. Check your permissions and the board before trying again.</p>`}
    ${step === "offline" && html`<p role="alert">Signing or consensus is temporarily unavailable. Nothing was sent.</p>`}
    ${step === "rejected" && html`<p role="alert">The node rejected the task. Check the description, domain and your access.</p>`}
    ${
      ["rejected", "offline"].includes(step) &&
      html`<button
        onClick=${() => {
          sent.current = false;
          set({ step: "edit" });
        }}
      >
        Edit task
      </button>`
    }
    ${
      step === "pending" &&
      html`<p role="status">
          A matching committed task isn’t available yet. Check again without
          resubmitting.
        </p>
        <small>Memory ID · ${record.id}</small>
        <button onClick=${() => check(record)}>Check again</button>`
    }
    ${
      step === "confirmed" &&
      html`<strong>Committed · ${record.domain}</strong>
        <p>${content}</p>
        <small>Memory ID · ${record.id}</small>
        ${renderCard && html`<button class="mx-primary" onClick=${() => set({ step: "card", record })}>Open board card</button>`}`
    }
    ${step === "card" && renderCard(record)}
  </dialog>`;
}
