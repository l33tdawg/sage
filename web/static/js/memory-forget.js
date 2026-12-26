import { fetchLineage } from "./api.js?v=1";
import { checkTrail } from "./memory-lineage.js?v=1";
import { taskSnapshot } from "./memory-evidence.js?v=1";

const { useLayoutEffect, useState, useRef } = preactHooks;
const html = window.html;

const messages = {
  queued: "Waiting to send.",
  skipped: "Skipped. No request sent.",
  sending: "Submitting the forget request…",
  challenge_opened:
    "Challenge opened. Another eligible reviewer must confirm before the memory is deprecated.",
  consensus_submitted:
    "Submitted to consensus. Deprecation has not been confirmed.",
  confirmation_pending:
    "Confirmation pending. Check the ledger before taking further action.",
  deprecated: "Deprecation confirmed. The audit history remains.",
  unknown:
    "Outcome unknown. The request may have reached the ledger. Check its status before submitting again.",
  stale:
    "Not sent. The reviewed memory could not be verified. Refresh and review it again.",
  denied: "Not authorized. Check operator access.",
  held: "Not sent. Signing is temporarily unavailable. Try again later.",
  rejected: "The ledger rejected the forget request.",
};
async function submit(id, review) {
  const c = new AbortController();
  const timeout = setTimeout(() => c.abort(), 30000);
  try {
    const res = await fetch(
      `/v1/dashboard/memory/${encodeURIComponent(id)}/forget`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(review),
        signal: c.signal,
        redirect: "error",
      },
    );
    if (res.status === 403 || res.status === 401) return "denied";
    if (res.status === 412) return "stale";
    const data = await res.json();
    if (review.terminal_status && res.ok && data.memory_id !== id)
      return "unknown";
    if (res.status === 503 && data.error?.startsWith("Not sent:"))
      return "held";
    if (
      res.status === 409 &&
      data.error?.startsWith("memory deprecation was rejected:")
    )
      return "rejected";
    if (res.status === 202 && data.status === "confirmation_pending")
      return data.status;
    if (
      res.status === 200 &&
      ["challenge_opened", "consensus_submitted", "deprecated"].includes(
        data.status,
      )
    )
      return data.status;
    return "unknown";
  } catch {
    return "unknown";
  } finally {
    clearTimeout(timeout);
  }
}

// Keep the queue outside both views. A forget event may reset the result
// list before the HTTP reply. Only access/recovery cancels queued work.
function useForget(sse) {
  const refresh = useRef(),
    locks = useRef(new Map()),
    active = useRef(),
    title = useRef();
  const [rows, setRows] = useState(null);
  const sending = !!active.current;
  useLayoutEffect(() => {
    const stop = () => {
      if (active.current) active.current.stop = true;
    };
    const off = ["access", "recovery"].map((name) => sse?.on(name, stop));
    return () => {
      stop();
      off.forEach((fn) => fn?.());
    };
  }, [sse]);
  useLayoutEffect(() => {
    if (sending) title.current?.focus();
  }, [sending]);
  async function sendBatch(items) {
    if (
      active.current ||
      !items.length ||
      new Set(items.map((i) => i.id)).size !== items.length ||
      items.some((i) => locks.current.has(i.id))
    )
      return;
    const job = (active.current = { stop: false });
    // Receipts retain ordering and IDs only, never excerpts or authors.
    const results = items.map(({ id }) => ({ id, status: "queued" }));
    for (const [index, { id, review }] of items.entries()) {
      if (job.stop) break;
      locks.current.set(id, "sending");
      results[index] = { id, status: "sending" };
      setRows([...results]);
      const status = await submit(id, review);
      results[index] = { id, status };
      if (["denied", "stale", "held", "rejected"].includes(status))
        locks.current.delete(id);
      else locks.current.set(id, status);
      if (
        ["unknown", "denied", "held", "confirmation_pending", "stale"].includes(
          status,
        )
      )
        break;
    }
    active.current = null;
    setRows(
      results.map((r) =>
        r.status === "queued" ? { ...r, status: "skipped" } : r,
      ),
    );
    refresh.current?.();
  }
  const batch = rows?.length > 1;
  return {
    send: (id, review) => sendBatch([{ id, review }]),
    sendBatch,
    refresh,
    sending,
    previous: (id) => messages[locks.current.get(id)],
    notice: (visible) =>
      rows &&
      html`<section class="mx-receipt" aria-label="Forget request">
        <div class="mx-row">
          <strong tabindex="-1" ref=${title}
            >${batch ? "Forget requests" : "Forget request"}</strong
          >
          ${
            !sending
              ? html`<button onClick=${() => setRows(null)}>Dismiss</button>`
              : batch &&
                html`<button
                  disabled=${active.current.stop}
                  onClick=${() => {
                    if (active.current) active.current.stop = true;
                    setRows([...rows]);
                  }}
                >
                  Stop after current
                </button>`
          }
        </div>
        ${
          batch
            ? html` <p role="status">
                  ${sending ? `Sending ${rows.findIndex((r) => r.status === "sending") + 1} of ${rows.length}` : `${rows.filter((r) => r.status === "deprecated").length} of ${rows.length} confirmed deprecated · ${rows.filter((r) => r.status === "skipped").length} skipped`}
                </p>
                <ol tabindex="0" aria-label="Outcomes in review order">
                  ${rows.map((r) => html`<li>${visible(r.id) && html`<small>Memory ${r.id}</small>`}${messages[r.status]}</li>`)}
                </ol>`
            : html`${visible(rows[0].id) && html`<small>Memory ${rows[0].id}</small>`}
                <p role="status">${messages[rows[0].status]}</p>`
        }
      </section>`,
  };
}

async function verify(record, signal) {
  let root = record.agent_is_root;
  if (record.terminal_status) {
    const card = await taskSnapshot(
      { ...record, expectedContent: record.content },
      true,
      signal,
    );
    if (card.task_status !== record.terminal_status) throw Error();
    root = card.agent_is_root === true;
  }
  const data = await fetchLineage(record.id, signal);
  const { record: m, chain_id } = checkTrail(data, { id: record.id });
  if (
    typeof chain_id !== "string" ||
    m.status !== "committed" ||
    m.domain !== record.domain ||
    (record.terminal_status && m.content !== record.content) ||
    m.author !== (root ? "CEREBRUM Root" : record.agent)
  )
    throw Error();
  return { m, chain_id };
}

function BulkForgetReview({ records, close, send, changed = false }) {
  const dialog = useRef();
  const [verified, setVerified] = useState(null),
    [count, setCount] = useState(0),
    [ack, setAck] = useState(false);
  const facts = records.filter(
    (r) => r.memory_type?.toLowerCase() === "fact",
  ).length;
  useLayoutEffect(() => {
    const el = dialog.current,
      c = new AbortController();
    el.showModal();
    async function load() {
      const items = [];
      for (const r of records) {
        if (c.signal.aborted) return;
        const item = await verify(r, c.signal);
        if (c.signal.aborted) return;
        if (items.length && item.chain_id !== items[0].chain_id) throw Error();
        items.push(item);
        setCount(items.length);
      }
      setVerified(items);
    }
    load().catch(() => {
      if (!c.signal.aborted) setVerified(false);
    });
    return () => {
      c.abort();
      el.close();
    };
  }, []);
  return html`<dialog
    class="mx-evidence mx-forget"
    aria-labelledby="mx-bulk-title"
    ref=${dialog}
    onClose=${close}
  >
    <div class="mx-row">
      <h2 id="mx-bulk-title">Review ${records.length} selected</h2>
      <button onClick=${() => dialog.current.close()}>Cancel</button>
    </div>
    ${
      changed
        ? html`<p role="alert">
            The task list changed. Nothing was sent. Cancel and review the board
            again.
          </p>`
        : verified === false
          ? html`<p role="alert">
              Could not verify every selected memory. Nothing was sent. Refresh
              and check access.
            </p>`
          : !verified
            ? html`<p role="status">
                Checking the ledger · ${count} of ${records.length}
              </p>`
            : html` <p>
                  Only these selected memories will be submitted, in order.
                  Deprecation removes them from normal recall and search but
                  preserves audit history. Another reviewer may need to confirm.
                </p>
                <small>Chain ${verified[0].chain_id}</small>
                <ol aria-label="Selected memories">
                  ${verified.map(
                    ({ m }, i) =>
                      html`<li>
                        <strong
                          >${m.domain} ·
                          ${records[i].memory_type}${records[i].terminal_status ? " · " + records[i].terminal_status : ""}</strong
                        >
                        <small>Filed by ${m.author} · ${m.id}</small>
                        <p class="mx-tag-content" tabindex="0">${m.content}</p>
                      </li>`,
                  )}
                </ol>
                ${facts > 0 && html`<label><input type="checkbox" checked=${ack} onChange=${(e) => setAck(e.target.checked)} /> Include ${facts} durable ${facts === 1 ? "fact" : "facts"} in this request</label>`}
                <button
                  class="mx-submit-forget"
                  disabled=${facts > 0 && !ack}
                  onClick=${() => {
                    dialog.current.close();
                    send(
                      verified.map(({ m, chain_id }, i) => ({
                        id: m.id,
                        review: {
                          chain_id,
                          content_hash: m.content_hash,
                          terminal_status: records[i].terminal_status,
                        },
                      })),
                    );
                  }}
                >
                  ${`Submit ${records.length} forget ${records.length === 1 ? "request" : "requests"}`}
                </button>`
    }
  </dialog>`;
}

function ForgetReview({ record, send, close }) {
  const dialog = useRef();
  const [review, setReview] = useState(null);
  useLayoutEffect(() => {
    const el = dialog.current,
      c = new AbortController();
    el.showModal();
    verify(record, c.signal)
      .then((result) => {
        if (!c.signal.aborted) setReview(result);
      })
      .catch(() => {
        if (!c.signal.aborted) setReview(false);
      });
    return () => {
      c.abort();
      el.close();
    };
  }, []);
  return html`<dialog
    class="mx-evidence mx-forget"
    aria-labelledby="mx-forget-title"
    ref=${dialog}
    onClose=${close}
  >
    <div class="mx-row">
      <h2 id="mx-forget-title">Review forget request</h2>
      <button onClick=${() => dialog.current.close()}>Cancel</button>
    </div>
    ${
      review === null
        ? html`<p role="status">Checking the ledger…</p>`
        : !review
          ? html`<p role="alert">
              Could not verify a committed memory. Refresh the view and check
              access.
            </p>`
          : html` <small
                >${review.m.domain} · Filed by ${review.m.author}</small
              >
              <p class="mx-tag-content" tabindex="0">${review.m.content}</p>
              <small>Memory ${review.m.id} · Chain ${review.chain_id}</small>
              <p>
                Once deprecated, this memory leaves normal search and recall.
                Its audit history remains. Another reviewer may need to confirm
                the request.
              </p>
              <button
                class="mx-submit-forget"
                onClick=${() => {
                  dialog.current.close();
                  send(record.id, {
                    chain_id: review.chain_id,
                    content_hash: review.m.content_hash,
                  });
                }}
              >
                Submit forget request
              </button>`
    }
  </dialog>`;
}

export { useForget, ForgetReview, BulkForgetReview };
