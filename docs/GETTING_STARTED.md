# Getting Started with SAGE Personal

SAGE Personal gives your AI assistant (Claude, ChatGPT) persistent memory across conversations. One binary, no Docker, no databases to manage — just install, connect, and your AI remembers everything.

### Why SAGE instead of a "memory skill" from the internet?

Those third-party MCP "skills" and plugins floating around? They get full access to your conversations, your files, your API keys. Some phone home. Some inject prompts. Some store your data on servers you've never heard of. And when they break, your AI starts doing things you didn't ask for.

SAGE runs **entirely on your machine**. Your memories live in a SQLite file in your home directory. Nothing leaves your laptop unless you explicitly configure a cloud embedding provider. The MCP server is a local binary that talks to a local database. No accounts, no telemetry, no surprises.

And because SAGE uses real consensus infrastructure (not just a JSON file), your memories have cryptographic integrity, confidence scoring, and a full audit trail. If you ever need to scale to a team or organization, the same protocol works — just add validators.

---

## Quick Install

### Mac desktop

On Apple Silicon Macs running **macOS 26 or later**, download the signed, notarized `SAGE-macOS-arm64.dmg` from [GitHub Releases](https://github.com/l33tdawg/sage/releases/latest), drag **SAGE** into **Applications**, and open it. SAGE opens CEREBRUM directly in a native macOS window (overlay titlebar, living 3D Brain, `Cmd+K` Spotlight, and live daemon CPU/RAM telemetry).

Intel Macs and older macOS releases stay on [stable v11](https://github.com/l33tdawg/sage/releases/tag/v11.26.10).

**Already using SAGE v11?** v12 replaces `SAGE.app` and opens your existing `~/.sage/` home in place on `app-v30` with zero chain reset, automatically repairing known MCP client configs and CLI symlinks on first boot. [Back up your stopped node and review the upgrade steps](UPGRADING.md#moving-from-v11-to-v12-on-mac) before replacing the app.

**New install:** Open **SAGE** from **Applications** and choose **Start my own SAGE** to create a personal node, optionally enable AES-256-GCM vault encryption, and connect Claude Code, Codex, Cursor, or ChatGPT.

### From Source (Go 1.26.12+)

```bash
git clone https://github.com/l33tdawg/sage.git
cd sage
go build -o sage-gui ./cmd/sage-gui/
sudo mv sage-gui /usr/local/bin/  # or add to your PATH
```

### Verify Installation

```bash
sage-gui version
# sage-gui v12.0.0-rc.10
```

---

## Setup

### Option A: GUI Setup Wizard

```bash
sage-gui setup
```

This opens a browser-based wizard that walks you through:
1. Choosing your embedding provider (OpenAI, Ollama, or hash-based)
2. Entering your API key (if using OpenAI)
3. Generating your MCP configuration

### Option B: Manual Setup

Create `~/.sage/config.yaml`:

```yaml
# Ollama — smart search, fully private (recommended)
embedding:
  provider: ollama
  base_url: http://localhost:11434
  model: nomic-embed-text
  dimension: 768
rest_addr: "127.0.0.1:8080"
```

Or for zero-setup (no Ollama needed):

```yaml
# Hash-based — keyword matching only, works offline
embedding:
  provider: hash
  dimension: 768
rest_addr: "127.0.0.1:8080"
```

---

## Start the Node

```bash
sage-gui serve
```

You'll see:

```
SAGE Personal is running!
Dashboard: http://localhost:8080/ui/
REST API:  http://localhost:8080/v1/
```

Open the dashboard in your browser to see the Brain Visualization: the **MRI** brain, a 3D, brain-shaped map of your AI's memory. Click any memory to see its "train of thought", click open space to reset back to all memories, click a domain lobe to drill in, and expand the Chain Activity bar to see real-time consensus events. See [BRAIN.md](BRAIN.md) for a full guide to reading it.

---

## First run: the onboarding wizard

The first time you open a fresh node's dashboard (empty brain, setup not yet done), SAGE greets you with a short **onboarding wizard**. It walks you from an empty brain to a private, recoverable setup:

1. **Choose how to start** - create a private SAGE on this computer, or join an existing SAGE network with a pairing code.
2. **Smart search** - optionally turn on recall by meaning. It runs privately on this computer, and SAGE handles setup.
3. **Connect an AI tool** - connect Claude Code, Codex, Cursor, ChatGPT, or another client so it gets persistent memory.
4. **Review sharing?** - skip this step or add a shortcut to Federation at the end of setup. Neither choice changes existing access. Use Federation to check or remove access.
5. **Protect and recover** - turn on encryption and save the recovery key needed if you forget the passphrase.
6. **Finish** - import existing conversations, open the guide, or continue into sharing setup.

Closing the wizard at any point marks onboarding done, so it never nags you again. You can **re-run it any time** from **Settings > Maintenance > Run setup** - handy if you skipped a step or want to connect another tool later. The wizard reuses the real setup screens (it does not duplicate them), so whatever you do inside it is the same thing you would do from Settings.

---

## Turn on smart (semantic) memory

Out of the box SAGE recalls by **keywords**. Turning on the bundled semantic embedder lets your agents find memories by **meaning** even when the wording differs. This is the biggest recall upgrade you can make, and it stays fully local.

Open the guided setup from the onboarding wizard, or from **Settings > Recall**. SAGE walks a non-technical path end to end:

1. **Install and start Ollama** - SAGE downloads a pinned Ollama runtime for your platform, verifies the asset checksum, installs it under `~/.sage/`, starts it on loopback, and proceeds only after the local API answers.
2. **Download the model** - it pulls `nomic-embed-text` (the embedder) through Ollama with live progress if you do not already have it.
3. **Re-embed your existing memories** - anything already in your brain is re-embedded so old and new memories are searchable the same way. This runs as a **background job on the node**: it survives closing the modal, reloading, or switching tabs, and a progress banner keeps you posted in every tab. Memories that cannot be read or embedded are surfaced honestly rather than silently skipped, and you can re-run setup to retry them.
4. **Switch recall over** - SAGE flips the node to the semantic embedder (a brief restart) and you are done.

The embedder is locked to **Ollama + nomic-embed-text** - this screen turns the bundled one on, it is not a "pick your own embedder" menu. Everything stays on your machine; nothing is sent to any cloud.

---

## The managed reranker (one click)

A **reranker** re-scores your recall results with a cross-encoder so the most relevant memories rise to the top. It is a recommended extra on top of semantic memory, and SAGE now sets it up for you with **one click** - no terminal, no package manager, nothing to install by hand.

From the onboarding wizard, or **Settings > Recall**, choose "Set up the reranker". After a single consent click, SAGE does all of this itself:

- **Downloads the engine** - a pinned [llama.cpp](https://github.com/ggml-org/llama.cpp) release build (Ollama has no rerank endpoint, so SAGE runs its own sidecar). It is **checksum-verified** (sha256) so a tampered or truncated download never lands.
- **Downloads the model** - the pinned `bge-reranker-v2-m3` cross-encoder GGUF, also checksum-verified, a one-time download (the engine plus model is roughly 650 MB total).
- **Runs and manages the process** - SAGE starts the sidecar on loopback, switches recall over to it, and **manages the process from then on**. Nothing leaves your machine.

The whole thing runs on the node, so it survives a dropped browser: if you close the tab mid-download, setup picks up where it left off next time. Each step is idempotent, so a retry resumes rather than restarts.

Prefer to bring your own? You can still point SAGE at any external TEI-compatible rerank server from **Settings > Recall**.

### Tuning recall (k)

**Settings > Recall** also exposes **results per query (k)**, adjustable from **3 to 20**. This is how many memories each recall returns. Higher values pair especially well with the reranker: retrieve a broader candidate set, then let the cross-encoder re-score it and float the best few to the top. A minimum-confidence slider (50-100%) filters by earned, decaying consensus confidence.

---

## Optional memory-quality judge

v11.23.14 adds a managed local judge to the experimental memory gate. It is
**off by default**. On a personal SQLite node, set
`SAGE_LOCAL_JUDGE_MODEL=sage-memory-judge:v17b` in the node's environment before
starting it. SAGE downloads and verifies the pinned model in the background;
memories wait for review while the judge is unavailable. The current managed
adapter judges every domain; Hunch's include/exempt settings apply only to the
Hunch service adapter.

Review held memories in **Settings → Memory gate**. An operator decision still
has to pass the built-in voter checks. Read the [memory-gate guide](reference/write-gate.md)
for setup, evidence uploads, and the qualification limits before enabling it.

## Connect an AI tool

The dashboard's **Connect an AI tool** flow (in the onboarding wizard, and on the Settings > Connection tab) writes the config for you. It first asks the one question that matters - is the tool on **this** computer, or **another** one - and then branches into three flows:

### 1. Same machine, one click

For ChatGPT desktop **Codex mode**, Claude Code, Codex CLI, Cursor, Windsurf, or Claude Desktop running on the same computer as SAGE. Pick the tool, give a project folder if it is a per-project client (Claude Code, Codex CLI, Cursor), and click Connect. SAGE **writes the config file itself** and the agent registers its own on-chain identity on first connect. Shared Claude Code/Codex registrations derive one provider-separated signer per canonical repository: linked worktrees and managed scratchpads reuse the primary repository signer instead of appearing as new agents, while Claude Code and Codex still do not share a key. An explicitly pinned worktree-local `SAGE_IDENTITY_PATH` opts into isolation and wins. Work does not use this local stdio configuration. Restart the tool and it picks up its SAGE connection. You manage its identity and permissions afterward on the Agents page, which shows the exact signer ID each grant applies to.

### 2. ChatGPT Work or remote MCP on another computer

For ChatGPT Work on the web or in the desktop app, the dashboard uses an OpenAI plugin and **Secure MCP Tunnel**; ChatGPT cannot invoke SAGE's local stdio MCP server directly. CEREBRUM downloads the pinned `tunnel-client` release if needed, writes the local profile for the running SAGE app, and starts the tunnel daemon in the background. You only open the OpenAI Platform and ChatGPT tabs, paste the real tunnel ID/runtime key, and click **Set up and start tunnel**. SAGE does not store the runtime key. For other tools on a different machine, use the LAN/VPN flow or a reachable HTTPS endpoint you manage. Bearer-only clients that run on the same machine (Cursor, Cline, Claude Desktop) can also connect directly to `https://localhost:8443` without a tunnel.

### 3. Another computer joins your SAGE network

To add a computer as a **node in your SAGE network**, open **Connect agent → Add a SAGE node** on the host. On the other computer, open **Federation → Join a SAGE network** and paste the full pairing code. Compare the six digits on both screens before approving. Keep the host window open until the other computer shows **Approved**. On that computer, choose **Restart & finish joining** to replace its network history and join as a peer. It keeps its stored memories and does not become a validator. A headless guest can run `sage-gui pair <full pairing code>` instead of using the app.

The legacy per-agent pairing-code endpoint remains available for compatibility, but the managed app no longer presents a short `SAG-…` code as a `sage-gui pair` argument. Named-agent registration offers local project setup or a downloadable bundle.

---

## Connect to Claude Desktop

This is the killer feature. Claude Desktop can read and write memories directly via MCP (Model Context Protocol). The **Connect an AI tool** flow above writes this config for you; the manual steps below are the reference if you would rather do it by hand.

### 1. Get your MCP config

```bash
sage-gui setup
# Or manually create it:
```

```json
{
  "mcpServers": {
    "sage": {
      "command": "/usr/local/bin/sage-gui",
      "args": ["mcp"],
      "env": {
        "SAGE_HOME": "~/.sage"
      }
    }
  }
}
```

> `SAGE_HOME` sets SAGE's data directory (default `~/.sage`). For the full list of
> environment variables — embeddings, hybrid recall, TLS, snapshots, and more —
> see [`reference/environment-variables.md`](reference/environment-variables.md).

### 2. Add to Claude Desktop

1. Open **Claude Desktop** > **Settings** > **Developer**
2. Click **Edit Config** under MCP Servers
3. Paste the JSON above
4. **Restart Claude Desktop**

### 3. Start using it

Just chat normally. SAGE v12.0.0-rc.10 advertises 38 MCP tools. Use `sage_message_close(message_id, reason)` for reviewed notices that need no answer; closing keeps history and clears future inbox reminders without sending a reply. The core workflow is:

| Tool | What it does |
|------|-------------|
| `sage_inception` | Initialize your AI's consciousness — run this first! |
| `sage_remember` | Store a memory (fact, observation, or inference) |
| `sage_recall` | Search memories by text (semantic similarity) |
| `sage_reflect` | End-of-task reflection — store what went right AND wrong |
| `sage_forget` | Mark a memory as deprecated |
| `sage_list` | Browse memories with filters |
| `sage_timeline` | View memories in a time range |
| `sage_status` | Check memory store health and stats |
| `sage_domains` | Page the caller's currently readable and owned domains |
| `sage_turn` | Per-turn memory cycle — recalls context and stores observations atomically |
| `sage_register` | Register an agent on-chain (auto-called on first connection) |
| `sage_task` | Create and manage persistent task items |
| `sage_backlog` | View and prioritize your task backlog |
| `sage_find_agent` | Resolve a local or authorized federated agent by human name |
| `sage_message_send` | Idempotently send work to one exact agent |
| `sage_inbox` | Passively inspect pending requests and task notices |
| `sage_message_claim` | Explicitly accept one authorized exact request |
| `sage_task_notice_ack` | Acknowledge one reviewed task assignment notice |
| `sage_message_reply` | Reply to one received message |
| `sage_message_replies` | Read the replies recipients returned for messages **you** sent |
| `sage_sessions` | List this agent's own live MCP claimant sessions on this node |
| `sage_message_status` / `sage_message_history` | Inspect sender-only lifecycle state and retained history |

Governance, quorum-scope, directory, federation, rename, reinstate, and
corroboration tools complete the advertised set. See the authoritative
[`reference/mcp-tools.md`](reference/mcp-tools.md). Deprecated `sage_pipe*`
compatibility aliases remain callable for older clients but are intentionally
absent from tool discovery.

Checking the inbox creates no reply obligation. Inspect pending requests with
`sage_inbox`, verify authorization, then accept a selected request explicitly
with `sage_message_claim(message_id=...)` before replying. Task notices stay
unread until `sage_task_notice_ack`. Repeated inspection claims nothing.

Message claims belong to a runtime identity, not merely to the agent key.
`sage_inbox` reports `claimant_identity_mode` and includes `claim_revision` in
claim coordination metadata. A takeover is always explicit: first decide that
the prior claimant is gone, then pass its exact `claimant_session_id` and
`claim_revision` to `sage_message_handoff`. SAGE does not auto-steal claims
because they are old. Stdio, Streamable HTTP, and SSE each reuse a durable
transport-scoped claimant identity when safe; corrupt identity state fails
closed, while a genuinely concurrent runtime receives its own ephemeral fence.

Claude Code and Codex hooks also compare the signed, payload-free inbox activity
`{version,epoch,seq}` state. The opaque 32-character database-incarnation epoch
survives restart and backup restore but changes with a fresh database, so a
preserved host cursor cannot suppress new activity after reinitialization. A
fresh assignment or reply can therefore be surfaced at the next
prompt even when it is not unfinished message work. This does not wake an
already-idle task, and replies/tasks never make the Stop hook block: message
wake remains the separate exact `{version,seq,pending}` unfinished-work state.

### First Time: Inception

The very first time your AI connects to SAGE, tell it:

> **You:** Call sage_inception to initialize your memory.

This seeds your AI's brain with foundational memories about how to use its memory system. From then on, the MCP server runs the session standing once during the MCP initialization handshake and returns adaptive lifecycle guidance through `initialize.instructions`. Tool results contain only their requested payloads, including when a client skips initialization; a later initialization returns the cached standing. The guidance adapts to the configured memory mode:
1. **Recall** relevant context at the start of every task
2. **Remember** important learnings during work
3. **Reflect** on what went right and wrong after tasks complete

### The Feedback Loop (Why This Works)

Research (Paper 4) proved that agents with institutional memory achieve statistically significant improvement over time (Spearman rho=0.716, p=0.020), while memoryless agents show no learning trend (rho=0.040, p=0.901). The key mechanism is storing BOTH successes and failures:

- **DOs**: approaches that worked, patterns to repeat (stored as high-confidence facts)
- **DON'Ts**: mistakes made, approaches that failed (stored as observations to avoid)

Both make the AI better. The `sage_reflect` tool captures this at the end of each significant task.

**Example conversation:**

> **You:** Read this architecture doc and remember the key decisions.
>
> **Claude:** *[uses sage_remember to store 5 key architecture decisions]*
>
> **You** (next conversation): What were the architecture decisions from that doc?
>
> **Claude:** *[uses sage_recall to find the stored decisions]*
> Based on what I remember: 1. We chose microservices over monolith because...

### Upgrading from an older version?

If you installed SAGE before v4.5 and your AI is not receiving the current
`sage_inception` boot guidance, you may be missing the **Claude Code hooks**
added in later versions. The hooks preserve session context and expose the
configured full, bookend, or on-demand memory mode; the server does not block
unrelated work merely because `sage_turn` was not called.

Re-run the installer in each project directory where you use SAGE:

```bash
cd /path/to/your/project
sage-gui mcp install
```

This is safe to run on existing installs — it won't overwrite your `.mcp.json`, but it will add/update the hook scripts and permissions that make everything work reliably. Restart your Claude Code session after running this.

**What the hooks do:**
- **Boot hook** (`SessionStart`) — tells the AI to call `sage_inception` at the start of every session
- **Turn hooks** (`PreCompact`, `Stop`, `PostToolUse`) — preserve useful bookend context before compaction/session end when the configured memory mode calls for it
- **Permissions** — auto-allows all SAGE MCP tools so the AI doesn't need to ask permission each time

---

## Connect to ChatGPT

The new ChatGPT desktop app contains Chat, Work, and Codex, but the connection differs by mode:

- **Codex mode on the same computer:** open **Connect an AI tool > On this computer > ChatGPT desktop — Codex**. SAGE merges its local MCP server into `~/.codex/config.toml`; that shared registration derives a distinct identity from each workspace rather than pinning every project to one `global-codex` key. Restart ChatGPT, select Codex, and start a new task.
- **ChatGPT Work (web or desktop):** open **Connect an AI tool > ChatGPT Work**. SAGE manages OpenAI's `tunnel-client` in the background, then Work uses SAGE through the installed plugin. The advanced command block is only a fallback for operators who want to run the daemon by hand.
- **Regular Chat:** remains supported in ChatGPT and starts from the **Quick chat** button, but it is not the local Codex MCP runtime.


---

## Brain Dashboard

Open `http://localhost:8080/ui/` to see the Brain Dashboard:

- **Neural Network View** — memories as glowing nodes, connections lighting up on recall
- **Timeline** — horizontal scrubber showing memory activity over time
- **Search** — semantic search across all memories
- **Stats** — total memories, domains, and activity

The dashboard updates in real-time via Server-Sent Events. When your AI stores or recalls a memory, you'll see it animate on screen.

---

## Multi-Agent Network

Once you have SAGE running for yourself, you can add more agents — other machines, family members, teammates, or dedicated AI assistants with different roles.

### When to add agents

- **Multiple machines** — Your laptop and desktop sharing the same memory
- **Family or household** — Each person gets their own agent with separate permissions
- **Small team** — Developers, researchers, or collaborators working with shared knowledge
- **Specialized AI assistants** — A coding agent, a research agent, and a writing agent, each with access to different memory domains

### Adding an agent via the CEREBRUM dashboard

Open `http://localhost:8080/ui/` and go to **Access Controls**. The governed flow is:

1. **Register the real client identity** — connect the tool so it self-registers its own Ed25519 signer; do not create or share a generic identity for several clients.
2. **Approve policy** — In **Access Controls**, choose Member, Manager, or Admin, then Standard, Companion, or Read-only operating mode and clearance 0–4.
3. **Approve a home domain** — Each ordinary local agent owns one non-shared home domain. The immutable agent ID and registered name stay fixed; **Rename agent** changes only its display label.
4. **Add Access Groups when needed** — Choose exact members, domains, and one explicit authority: Read, Read + write, or Read + write + modify. Ownership never moves merely because a group changes.

### Add another computer to your SAGE network

Joining replaces the joining computer’s network history. Its stored memories
are kept. If you’ve used SAGE on that computer, make a backup in **Settings →
Maintenance** first. To share selected memories while keeping two independent
networks, use Federation instead.

1. On the host, open **Connect agent → Add a SAGE node** and start pairing.
2. Copy the full pairing code shown there.
3. On the other computer, open **Federation → Join a SAGE network**, paste the code, and select **Join**.
4. Compare the six-digit code on both screens. Approve on the host only if the codes match.
5. Keep the host window open until the joining computer shows **Approved**. Closing it earlier can interrupt delivery.
6. On the joining computer, select **Restart & finish joining** to confirm the change.

In the v12 dashboard, approving on the host alone does not change the joining
computer’s network. The approval expires after five minutes. If you close
the page, use **Resume pending join** to check its status. To stop, select
**Cancel join**. If cancellation fails, retry it before restarting SAGE.

Use a fresh pairing code for each computer or new attempt. If the host’s code expires after the joining computer shows **Approved**, finish on that computer while its approval is valid.

The app requires no terminal or port forwarding. On a headless guest, stop its node before running `sage-gui pair <full pairing code>`. The command applies the join directly after host approval. Wait for **Joined the network** before closing the host window, then start the guest.

### Access Group configuration

Domains are the knowledge categories your agents work with (e.g., "security", "finance", "personal", "code"). An agent always retains ownership of its home domain. Cross-agent access is additive and comes from exact Access Group membership:

- **Read** — Members can query the selected group domains.
- **Read + write** — Members can also propose memories without changing ownership.
- **Read + write + modify** — Members can also use governed modify/deprecate workflows.

Set these in **Access Controls**. Removing a member revokes only group-derived
authority and does not move or erase its home domain. Federated linked readers
remain a separate read-only principal kind and can never become local group
members through federation.

A few practical examples:
- Your personal agent: owns and fully controls its home domain.
- A household group: Read + write on the exact `household` domains selected by their owners.
- A guest agent: Read-only profile plus group Read on an exact public domain.

### On-Chain Agent Identity (v3.5)

Starting in v3.5, agent identity is a first-class on-chain concept. When you add an agent — whether via the dashboard, REST API, or MCP — the registration goes through CometBFT consensus.

**What this means for you:**
- Every agent registration is cryptographically signed and committed to the chain
- Display-name, bio, and governed policy changes are auditable on-chain; immutable registration name and agent ID do not change
- Agents auto-register on their first MCP connection — no manual setup required
- Agents self-register through `POST /v1/agent/register`; the local human then
  approves or changes role, operating mode, clearance, home domain, and Access
  Groups atomically in CEREBRUM Access Controls. The historical per-field
  permission mutation route is retired on governed nodes.
- Existing agents from pre-v3.5 are automatically migrated to on-chain identity on first boot

Caller-visible memory is derived from current ownership, exact Access Groups,
legacy direct grants where still supported, clearance/classification, and hard
profile restrictions. There is no current “all agents see everything” default.

### Using Custom Identity Paths (Multiple Agents on the same machine)

You can now run multiple independent agents cleanly with one environment variable:

```bash
# In each tmux tab (example)
SAGE_IDENTITY_PATH=~/.sage/identities/agent-01.key   claude-code --project myproject
SAGE_IDENTITY_PATH=~/.sage/identities/agent-02.key   claude-code --project myproject
SAGE_IDENTITY_PATH=~/.sage/identities/agent-03.key   claude-code --project myproject
SAGE_IDENTITY_PATH=~/.sage/identities/agent-04.key   claude-code --project myproject
```

Each agent automatically gets its own permanent key file and unique Agent ID, while still sharing the same memory ledger.

---

## Using your own Ollama for Local Embeddings

The guided smart-memory setup above is the recommended path: SAGE installs, starts, and checks the local Ollama runtime for you. If you prefer to manage Ollama yourself, you can still configure SAGE manually:

1. Install and start Ollama from https://ollama.ai
2. Pull the embedding model:
   ```bash
   ollama pull nomic-embed-text
   ```
3. Configure SAGE:
   ```yaml
   embedding:
     provider: ollama
     base_url: http://localhost:11434
     model: nomic-embed-text
     dimension: 768
   ```

This gives you semantic search without any data leaving your machine.

---

## Embedding Providers

Privacy first. Your memories never leave your machine.

| Provider | Quality | Privacy | Cost | Setup |
|----------|---------|---------|------|-------|
| **Ollama** | Smart semantic search | Fully local | Free | Guided SAGE setup |
| **Hash** | Keyword matching only | Fully local | Free | Nothing needed |

The hash provider generates deterministic pseudo-embeddings from text hashes. It works offline with zero setup but doesn't provide semantic similarity. Upgrade to Ollama when you want your AI to find related memories even with different wording.

---

## Data & Storage

All data lives in `~/.sage/`:

```
~/.sage/
├── config.yaml          # Your configuration
├── agent.key            # Stable node federation transport key
└── data/
    ├── sage.db           # SQLite database (all memories)
    ├── badger/           # On-chain state (hashes, consensus)
    └── cometbft/         # CometBFT node data
```

`agent.key` is generated once on a genuinely fresh node. Federation peers pin
its public identity during JOIN, so app-v23 Root handover does not replace it.
Back it up with the data directory: an initialized node refuses to silently
generate a different key if this file is missing or corrupt.

### Backup

Use **Settings > Maintenance > Export backup** for a portable memory export.
For disaster recovery of the entire node, stop SAGE and copy the complete
`~/.sage` directory—including Badger, CometBFT history, SQLite projections,
keys, certificates, and configuration—as one consistent backup. Copying only a
live `sage.db` file is not a chain backup.

### Start over safely

Do not delete `~/.sage/data` on a lived-in node: that discards consensus history
and is not an upgrade or repair procedure. Export first. If you intentionally
want an unrelated fresh SAGE, create it under a new empty `SAGE_HOME`; restore
the complete stopped-node backup when you intend to recover the existing SAGE.

---

## How It Works

Under the hood, SAGE Personal runs a real BFT consensus engine (CometBFT) with a per-node memory auto-voter that signs votes with the node's own consensus key. Every memory goes through the full governance pipeline:

1. **Propose** — memory submitted via MCP or REST API
2. **Pre-Validate** — deterministic application checks reject malformed,
   duplicate, low-quality, or policy-invalid content before voting.
3. **Vote** — each SAGE node's memory auto-voter casts one signed validator
   vote. A personal node is one node/one vote; adding consensus validators adds
   independent voting power under the governed validator set.
4. **BFT quorum and commit** — CometBFT orders the signed transactions; SAGE
   reaches its weighted threshold, commits canonical state to BadgerDB, and
   updates SQLite/PostgreSQL serving projections.

This means a personal SAGE uses the same consensus application and transaction
path as a multi-validator deployment without pretending that four in-process
checks are four independent nodes.

### Upgrading from v3.x

Current SAGE releases do not reset or rebuild an existing chain during an
ordinary upgrade, and they do not rewrite memory statuses as startup cleanup.
SQLite is a serving projection, not a substitute for canonical Badger and
CometBFT history. Very old or unknown lineages fail closed and require a
history-preserving migration or restoration of a complete stopped-node backup.

---

## Migrating to Full SAGE

When you outgrow personal mode, use the authenticated same-chain node-join and
governed validator-management flows. Do not export SQLite and initialize an
unrelated four-node chain as an “upgrade”; existing chains advance in place and
retain their canonical history. See the main [README](../README.md) and
[`ARCHITECTURE.md`](ARCHITECTURE.md).

---

## Troubleshooting

**sage-gui serve fails with "address already in use"**
Another process is using port 8080. Either stop it or change the port in `~/.sage/config.yaml`:
```yaml
rest_addr: "127.0.0.1:8081"
```

**Claude Desktop doesn't show SAGE tools**
1. Make sure `sage-gui serve` is running
2. Check the MCP config path is correct
3. Restart Claude Desktop completely

**"embedding provider error"**
- OpenAI: verify your API key is valid and has credits
- Ollama: reopen the smart-memory setup from CEREBRUM so SAGE can check the local runtime, model, and re-embedding status
- Switch to hash provider for zero-dependency operation

**Where are my memories?**
`~/.sage/data/sage.db` — standard SQLite database. You can inspect it with any SQLite client:
```bash
sqlite3 ~/.sage/data/sage.db "SELECT memory_id, domain_tag, status FROM memories LIMIT 10;"
```
