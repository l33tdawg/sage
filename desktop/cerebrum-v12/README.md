# CEREBRUM 12 · Memory, time and ownership

## Dashboard preview

In a build of this branch, choose **Try v12** from Home or open `/ui/#/explore`. **Home** returns to the current dashboard. The explorer requests up to 250 committed memories through the existing dashboard graph. Search covers loaded excerpts and metadata. **Connect agent** offers tool setup, registration and activity checks.

**Historical memories need review** shows how many records are preserved outside the map after automatic repair. Only aggregate counts load initially. Choose **Review records** as the current Root to inspect the historical author, memory ID, preview and reason. **Associate selected** links a current agent without changing authorship or access. Expand **Domain access and ownership** for separate grant and transfer actions. A transfer can affect the entire owning domain tree, including records outside the selection. **Retry automatic repair** requests a fresh scan. Deprecation permanently excludes the selected records (or all remaining records if none are selected) from repair and requires the displayed confirmation phrase. The original history remains available for audit.

Choose **Import** in the explorer sidebar, select or drop one export and check the filename. **Preview file** sends it to your node for a ten-minute review. The sample shows up to ten records. Repeats are counted across the whole parsed file, including identical content in different domains. The preview does not search existing memories. Confirm only after checking the sample and notes.

**Status at submission** distinguishes local saves, pending votes, committed memories and rejected submissions. The snapshot does not track later votes. Repeated content can be rejected after submission. If the outcome is unknown, check **Search library** using **All (active)** and **Deprecated (audit)** before trying again. Stopping the wait cannot undo an earlier submission.

Choose **Node health** in the explorer sidebar to check the current node without moving the timeline. Each feed refreshes independently. An overdue or denied feed hides its readings. **Refresh now** checks again. A long block interval without pending transactions is normal on an idle chain. Validator membership does not prove live quorum, and active federation agreements do not establish reachability. Start embedding or reranker setup from **Embeddings**. Close to return to the investigation, or choose **Open full Overview** to leave the explorer.

On narrow screens, **Inspect selection** below the map pauses playback and moves focus to the selected memory. **Back to map** returns to the same timeline position. At **Latest**, use the evidence rows to inspect sources, task ownership or message references. Editing tags and reviewing a forget request are separate actions.

**Live updates on** means the dashboard event stream is connected. Events prompt a fresh graph read; the explorer never adds records from event payloads. Routine updates and **Refresh** preserve the view, filters and selected memory when still visible. If an hour or thread falls outside the loaded window, choose **Show all hours** or **Exit thread**. Access, forget and recovery events clear the map and open evidence before reloading. A failed read clears the view; choose **Try again** once access or connectivity returns. While disconnected, use **Refresh** for a new snapshot. Reconnecting also requests a fresh graph. The stream is not an audit log and does not guarantee that every change has a corresponding event.

Choose **Quick tour** to highlight the controls available in your current view. Use the left and right arrows or **Back** and **Next**. Playback pauses during the tour. **Esc** returns to your workspace with the filters intact. Opening evidence, looking up messages or starting agent setup takes a separate action.

**Search library** sends your search text and domain to the dashboard’s content and domain search, starting with committed records. The map’s time and thread filters do not apply. Use the agent and tag filters for metadata. Choose **Inspect** for full text, editing and evidence, including records outside the map. If more results are available, continue with **Load more memories** or **Search older memories**. **Back to map** requests a fresh graph with the original text and domain, selecting the original record if still visible.

For a single committed record, choose **Inspect** in the library or select it on the live map. **Edit tags** and **Review forget request** use the same verified record in both places. Access, recovery and forget events clear open library details and request fresh results.

**Review forget request** shows the committed text, author, domain, chain and ID. Only **Submit forget request** sends a challenge. An open challenge needs another eligible reviewer. A submission, timeout or missing map point does not prove deprecation. The last receipt survives map reloads and switching between the map and **Search library**. It shows the memory ID only when the current results contain it. Dismissing the receipt does not enable another request for a pending memory. Leaving Explore resets this protection. Check the ledger before trying again after navigating away.

To organize a selection in **Search library**, select up to 500 memories and choose **Add tag**. The result distinguishes new additions, existing tags and failed updates. Failed records still in the results are marked. **Domain ownership** opens a separate review: changing ownership affects every memory in a domain, including records outside the selection. Authorship and the committed domain stay fixed.

For **Domain ownership → Review whole-domain transfer**, choose one domain and check the ledger owner. The filer may be a different agent. Select an eligible local recipient and compare both IDs before choosing **Transfer whole domain**. Unrelated grants will be removed. Cancel or press Escape before submitting to leave ownership alone. If the owner changes during review, start again. If the outcome is unknown, check governance history and current ownership before retrying. Reviewed transfers require app-v26 and a single validator.

For a batch, select committed memories in **Search library** and choose **Forget**. Review the numbered list and acknowledge any durable facts. If verification fails for any record, nothing is submitted. Requests run one at a time. **Stop after current** leaves the current request in flight. Access changes, recovery, a failed permission or record check, unavailable signing, or a pending or unknown response stop the queue. Read outcomes in review order; skipped records were never sent. Only confirmed deprecations count toward the total.

At **Latest**, select a memory and choose **Edit tags**. Check the full record and author, add or remove tags, then choose **Save tags**. Closing before saving discards the draft. A verified source trail is required. The domain stays fixed. If another editor saved first, **Reload tags** to review the new list before trying again. Tags are local metadata, not ledger evidence.

**Connect agent** opens over your current workspace. Closing setup keeps your selection and search. Choose **On this computer**, **ChatGPT Work** or **Tool on another computer** to configure a tool. For a separate identity, choose **Register a named agent**, review its details and delivery method, then choose **Create Agent**. Registration and access approval are separate. If registration or deployment is unconfirmed, check **Agents** before trying again.

After local configuration, restart the tool and start a new session. At the latest date, choose **Check agent activity**. Select the exact ID and inspect an authored memory or sent message you recognize. A configuration file, registration or past activity alone does not establish a live connection.

Select a point or list item, then **Follow thread**. The map draws only recorded links involving the selection. Position is for orientation; proximity and same-domain layout edges are not evidence. Playback filters by creation time within the current snapshot. It does not reconstruct historical link or permission changes. **Filed by** identifies the submitting agent, not a task owner.

Switch from **3D brain** to **2D links** to read the selected memory’s direct relationships. For example, “Supported by” means the linked memory supports the selection. Choose a linked memory to inspect its own connections, or return to the same 3D angle. Both views respect the same filters and time cutoff. The diagram works without the 3D surface asset. This covers direct link navigation in the live explorer; full MRI controls and installed-app parity are still open.

Open **Map options** to hide legacy parent relationships on both maps with **Typed links only**. The inspector and thread retain those links. In 3D, the key names visible relationships relative to the selected memory. **Surface** dims the brain without dimming memories. **Link flow** pulses on selection by default; choose **Repeat** or **Off**. Motion represents recorded direction, not new activity. **Auto-rotate** stops when you drag or use an arrow key. Reduce Motion turns off continuous motion and animated pulses.

Choose **Agent connections** at the latest date to inspect the selected author or another visible agent. Peer bars compare retained local messages with the busiest visible peer (blue sent, teal received). A peer name opens that agent. **Search conversation** requests message history separately and restricts results to the two exact local IDs in either direction. Use **Search older messages** to go beyond the current page. A reference opens a memory only if it is on the current map.

In **Message history**, choose **Received messages** or **Sent messages** for one agent. These views include operator notes and federated exchanges where the selected ID is the local endpoint. They can show messages even when the local peer count is zero. Provider-only delivery does not establish an exact recipient. Search by text, chain or message ID, then expand a result for the delivery deadline and recorded times. The deadline is not the deletion date. Opening history never claims work or marks it read. Escape returns to the selected agent.

The **Message traffic** brain centers the selected agent and draws its visible peers. Blue arrows go out and green arrows come in. Select a point or peer name to change focus. **Hide 3D** keeps the picker, counts, conversations and memory list available. Automatic rotation is optional; Reduce Motion disables animation.

Choose **All agents** for the whole visible roster, including agents with no retained traffic shown. Larger points have more visible traffic. Search the list by name, ID, role or domain and sort by traffic, latest retained message or name. The list filter leaves the network intact. For a dense network, select an individual agent to inspect specific directions and counts. This overview also opens when the memory’s author is not in the visible roster.

**Authored memories** uses a separate permission check and shows up to 24 high-confidence committed excerpts, independent of map filters. **Map corroborators** centers one memory and connects it to the author in gold and visible corroborators in green. Select the memory to inspect its source trail or choose **Back to traffic**. Corroboration is not message traffic, and neither proves why a memory was filed.

In a thread, choose **Filed by** to step through one contributor’s submissions without removing other contributors from the map. Names can repeat; the picker distinguishes agent IDs. Use the arrow keys, Home or End on a card. **Path from start** shows one shortest route using only records visible at the selected date. It describes recorded relationships, not why an agent reached a conclusion. **Exit thread** restores the original selection and date.

Open **Activity by hour** below the slider to compare hours across dates. Start with the latest loaded day or choose the current hour and preceding 23 hours at retrieval. Counts reflect the loaded search, domain and thread before playback, not the full ledger. Arrow keys skip empty hours; Space toggles the focused hour. Selecting hours switches map timestamps to UTC and excludes undated records. **Latest** advances to the end of the selected hours; **Clear hours** removes that filter. Exiting a thread restores the hours chosen before entering.

At **Latest**, choose **View source trail** to inspect the full record, creation-time signing identities when recorded, and sources declared with `derived_from`. Follow a source or a derived record beyond the graph window. Each step, including Back, checks the ledger again. Challenged records are marked. Reverse lookup checks up to 32 entries. A declared source documents a relationship; it does not prove the claim or supply a missing rationale.

The source map centers the current record. Arrows point from **S** (declared source) toward the center and from the center toward **D** (derived record). A **!** marks a challenged neighbor. Focus a numbered point to highlight its list entry, then press Enter to follow it. Each side shows up to four records at once; page through larger sets beside each heading. Drag or use the arrow keys to rotate. Reduce Motion keeps the arrows without the moving pulse. Close or press Escape to return to the same explorer selection and filters.

Choose **Open board card** in the explorer’s ownership history to inspect or update that exact task. This works from the map and library, even for completed work outside the board’s recent window. **Back to ownership** requests fresh history. **Close** returns to the original view. Unavailable or mismatched records never fall back to a title search.

At **Latest**, open **Task board** to search up to 500 tasks independently of the map. Filter by status, domain, filing agent, assignee or provider. Include older done and dropped tasks to see beyond seven days within this window. For a committed task under **Needs status**, choose **View ownership** → **Open board card** → **Change status** and choose its first status. Close the card to return to the filtered board. Choose a status and **Arrange** to move visible committed tasks with **Move up** and **Move down**. **Save order** checks the result against the board. Filtered and older hidden tasks keep their positions.

For Done or Dropped, **Review clear** lists eligible visible tasks without an outstanding request. Check the IDs and full memories before submitting. Clearing requests deprecation from normal recall and search; audit history remains. Review the individual outcomes in submission order. A pending confirmation stops the queue.

For a committed Planned task, choose **Edit task**. Compare the descriptions and owner, then **Create replacement**. The new task stays in the same domain and starts unassigned. **Check again** reads the submitted ID without creating a duplicate. After confirmation, **Retire original** moves the original to Dropped and records the edit under **View ownership** on both cards. Close instead to keep both. If either task changes or confirmation is lost, check both IDs before doing anything else.

Choose **Change status** to review the current owner, last pickup and effect of closing work. **Mark as Done** records a board action, not an agent completion. To resume Done or Dropped work, choose **Planned** → **Reopen as Planned**. The card becomes unassigned. Previous pickup is historical. If the result is unconfirmed, inspect ownership before making another change.

On a Planned or In progress card, choose **Assign task** or **Change assignment**. Compare the full local agent ID and pickup details before confirming. Assignment moves work to In progress and creates an inbox notice. Only a separate pickup shows that the agent started. **Review unassignment** clears the owner and current pickup, keeps the status and sends no new notice. If confirmation is missing, check ownership before trying again.

For **Planned** or **In progress**, choose **Review move to Dropped**. Check the visible committed tasks, including their IDs, assignees and pickup details. The board verifies each change before moving the next task. **Stop after current** leaves the remaining tasks untouched. If an outcome is unconfirmed, inspect ownership before retrying. Dropped tasks retain their history. Reopening requires a new handoff.

At **Latest**, select a task → **Task ownership**, or choose **Ownership** on the task board. The latest 100 local changes show assignments, pickup, completion, dropping and reopening in reverse event order. Agent actions identify the acting agent. Board actions don’t identify an individual operator. History starts with changes recorded by this build on this node. These are local records, not consensus proofs.

At **Latest**, choose **New task** even on an empty map. Review the description and domain before creating an unassigned task. **Open board card** appears only after the committed ID, author, domain and description match. **Check again** reads that ID without creating another task. **Stop waiting** ends the wait but cannot cancel a submission. If there’s no receipt, check the board before trying again. Close the card to return to your selection and filters.

Up to 100 retained assignment notices appear separately in descending version order. Notice creation can occur after assignment. Acknowledgment is separate from pickup, and terminal attribution does not prove who closed a task. A gap may reflect an unassignment or other transition; it is not evidence of another owner.

In **Task ownership**, choose **Search task references** to find messages or replies that mention the task ID, or message IDs named in the task. To investigate a specific change, use **Search agent messages** for one recorded participant or **Search handoff messages** for conversations between the two recorded assignees, in either direction. These searches use exact local agent IDs. Check **Only references to this memory** to narrow the conversation to ID matches. A participant match may concern other work, and even an ID match does not establish why an agent acted.

Each search checks access to the task and the selected event before fetching messages and again before showing results. **Back to ownership** refreshes the history and returns focus to the original search button if it still exists.

**Search messages** starts with the 100 most recent visible messages. **Find message references** starts with the selected record. With a search or reference filter, choose **Search older messages** to check up to four older pages of 25, stopping at the first page with matches. **Previous page** revisits the prior displayed page; **Newest messages** starts again from the latest records. Search terms stay in the browser. Only the current page of messages is displayed, and each page requires current operator access.

The main **Search messages** view shows totals for all retained messages visible to the operator. The **Delivery status** menu counts only the current page after text, participant and reference filters. A zero in this menu does not rule out older matches. Task, memory and agent-pair searches do not show global totals.

The newest page checks for changes every ten seconds, after reconnecting and on message events. The search text and delivery filter stay in place. While reading an expanded message, composing a note, scrolling away from the top or browsing older pages, only the totals update. **Pause updates** stops automatic checks until you resume or leave the dialog. Access changes can still close the view.

From the main **Search messages** view, choose **New note**. Select an active local agent, check the full ID and review the text. **Send note** queues only the reviewed note and intent as the operator. A changed recipient requires a new selection. **Pending** confirms submission, not pickup. **Find in history** searches fresh results using the returned message ID; **Back to messages** keeps the original search. If delivery is unconfirmed, check history before considering another send.

Expand a result to follow a reference back into the filtered memory view. Choose **Inspect completion** on a completed local message to see the recorded times and claimant, even when the linked journal is outside the map. **Back to message** keeps your search and position. Each inspection checks operator access and reads the retained message again.

Current governed nodes retain completion history without automatically creating journal memories. When a legacy message links to a visible committed system observation, the inspector shows its content, memory ID and hash. This link records completion. An ID in a message, result, excerpt or tag is only a text mention. Neither establishes why an agent filed a fact. Refreshing reloads the selected feed and clears stale details on failure.

The explorer shares its renderer with the offline study below. Direct message citations, complete handoff history and the full guided practice flow are still study-only. Verify these against authorized event records before replacing the current dashboard.

## Offline design study

Run `node desktop/cerebrum-v12/build.mjs desktop/cerebrum-v12/preview.html` from the repo root, then open the generated file. No server, network requests or live writes. The build embeds the existing brain mesh. The names, study results, timestamps, evidence and permissions are fictitious. Refresh to reset.

Start on **A dedicated inbox**. Open **Decision · D04** → **M23** → **Reading patterns**. Open **Audit trail**, drag the date to Dec 3 and compare it with Dec 12. T41 passes from Rivet to Iris. Iris completes it; the follow-up belongs to Mira under a different ID. Search Messages for “both trials” to enter from the opposite direction.

## Guided walkthrough

Use **Guided tour** in the toolbar. The eight steps demonstrate the selected point, record status, source decision, handoff, time cutoff, message search, citation and setup. Drag the practice slider to Dec 12 and search for “both trials”. Back revisits a step; Escape or End tour restores your previous view. Try setup opens a separate simulation.

**Connect agent** distinguishes local tools, remote clients and separate SAGE nodes. The local and remote examples show identity, scope and proposed access before adding Atlas to the in-memory roster. No tool is configured and no credentials are requested. **Inspect record** explains confidence separately from commitment. Sample sharing is a domain-level illustration, not an effective permission calculation.

## Evidence model for the live build

- Keep immutable author, domain owner, current assignee, worker, completer, sender, recipient, decision author and recording agent distinct. Display names can change. Bind to stable IDs and chain of origin. A thread is a view across records, not a new grant.
- Represent each assignment, acceptance, reassignment, completion and follow-up as a separately timestamped event. Show task ID, actor, prior and new assignee, result and source reference. The [open-task projection](../../docs/reference/rest-api.md#L613) is not a history. Never infer a transfer from an agent mention, current status, or [session handoff](../../docs/reference/mcp-tools.md#L1187).
- A decision cites its inputs and records a stated rationale. Its resulting fact points back to that decision. Distinguish authenticated [derived parents](../../docs/reference/rest-api.md#L93), explicit [typed links](../../docs/reference/rest-api.md#L867), later citations and suggested topics. Only draw authorized edges. A committed submission does not establish truth.
- A timeline cutoff filters records and relationships by when each was recorded. Never replay historical permissions. Require current authority on each endpoint and each message payload, including search snippets, counts and exports. A domain read grant alone does not grant access to associated messages. Honor [message retention and read boundaries](../../docs/reference/concepts/message-reply-lifecycle.md#L74). Show gaps only when disclosure is authorized. Do not infer missing evidence.
- In production, join by immutable event and source IDs, not sample array offsets, same-day timestamps or matching text. Record source revision/hash, event time, receipt time, status and explicit task/message/memory references at write time. Preserve conflicting evidence and corrections. Distinguish off-chain activity from consensus evidence. The demo uses daily steps, not a reconstruction of historical node state.

## Destination coverage, not parity sign-off

Baseline: [dashboard router](../../web/static/js/app.js#L15843), [native attachment](../sage-shell/src/main.rs#L411). Keep existing paths and guarded navigation while migrating. Each row needs installed and browser acceptance for success, empty, offline, denied, keyboard-only and recovery paths. Retain browser CEREBRUM until every action has an equivalent.

| Existing destination | Proposed entry | Exercisable here | Still to carry over or prove |
| --- | --- | --- | --- |
| Brain / home | Memory → Brain, List, Trail | Rotate, zoom, domain and thread focus, inspect, scrub, playback | 2D/3D and MRI controls, live graph, time buckets, provenance, adoption, edit tags/domain, forget, confirm |
| Search | Search or ⌘K | Memory, message and command lookup | Semantic ranking, filters, paging, bulk operations, transfer and recovery |
| Tasks | Tasks | Inspect, complete, reopen a sample | Board, create, assign, claim, filter, historical event receipts |
| Pipeline | Messages | Search sender, recipient, text and ID; open citations and trail | Inbox/outbox, send, reply, close, session claim, handoff, receipt and retention behavior |
| Import | Import | Seven source entries | Chromium review and restore; seven representative export formats through dashboard routes; sequential repeat through one-validator quorum. Still verify installed Mac file selection and real provider exports. |
| Network | Agents | Author drill-down and local / remote setup simulation | Enrollment, provider wizards, connection tests, remote setup, activity, recovery, removal |
| Access | Access controls | Preview a sample domain grant and revoke | Agent matrix, groups, federation permissions, review queue, pending edits and effective permission checks |
| Federation | Sharing & sync | Entry points, sample shared domain | Host/join, identity checks, grants, Copy, groups, routing, revocation, offline reconnect |
| Overview | My Mac → Node health | Entry points | Live health, ledger, agents, chain activity, recovery and updates |
| Settings | Settings | Appearance and seven original sections represented | Connection, recall, encryption, maintenance, gate, updates, all model and accessibility controls |
| Cross-cutting | Help, startup, recovery | Navigation, theme switch, guided tour | Help content, lock/unlock, setup, permissions, login, updates, fallback, VoiceOver, motion and zoom |

The source uses fixed, trusted sample strings. Do not substitute remote HTML or agent content into these templates. Port approved interactions to the application renderer with text escaping and existing authorization checks.
