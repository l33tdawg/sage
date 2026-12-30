# SAGE Documentation

The central documentation resource for **SAGE** — Sovereign Agent Governed Experience, a governed, BFT-consensus-validated institutional memory layer for AI agents.

> Looking for the project landing page? It lives at **https://l33tdawg.github.io/sage/** (served from the `gh-pages` branch). This folder is documentation only.

---

## Start here

| If you want to… | Read |
|-----------------|------|
| **Integrate an agent / look up exact API, SDK, MCP, or behavior** | **[`reference/INDEX.md`](reference/INDEX.md)** — the authoritative, code-verified reference (cites `file:line`). Point agents here. |
| Get a node running and submit your first memory | [`GETTING_STARTED.md`](GETTING_STARTED.md) |
| Upgrade an existing v10/v11 node in place (including v11 → v12 on Mac) | [`UPGRADING.md`](UPGRADING.md) |
| Understand the system design (BFT, RBAC, federation, storage) | [`ARCHITECTURE.md`](ARCHITECTURE.md) |
| Connect your whole SAGE to another network (federation join) | [`FEDERATION.md`](FEDERATION.md) |
| Read + navigate the CEREBRUM 3D Brain view | [`BRAIN.md`](BRAIN.md) |
| Use Memory Explorer, source trails, time travel, and live activity | [`../desktop/cerebrum-v12/README.md`](../desktop/cerebrum-v12/README.md) |
| Store local secrets and enforce credential write guards | [`reference/secrets.md`](reference/secrets.md) |
| Bootstrap an admin / org / clearance setup | [`ADMIN_BOOTSTRAP.md`](ADMIN_BOOTSTRAP.md) |
| Enable the optional memory-quality judge or attach source evidence | [`reference/write-gate.md`](reference/write-gate.md) — off by default; held memories require operator review |
| Configure lifecycle hooks | [`HOOKS.md`](HOOKS.md) |
| Review the native desktop architecture | [`desktop-shell-decision.md`](desktop-shell-decision.md), [`native-app-daemon-contract.md`](native-app-daemon-contract.md), [`native-shell-quality-gates.md`](native-shell-quality-gates.md), [`design/macos-production-bundle.md`](design/macos-production-bundle.md) |

---

## The reference (`reference/`)

The code-verified source of truth. When it disagrees with anything else, it wins.

- [`reference/rest-api.md`](reference/rest-api.md) — every HTTP endpoint
- [`reference/python-sdk.md`](reference/python-sdk.md) — full `SageClient` / `AsyncSageClient` surface (package `sage-agent-sdk`)
- [`reference/mcp-tools.md`](reference/mcp-tools.md) — every `sage_*` MCP tool + the boot sequence
- [`reference/write-gate.md`](reference/write-gate.md) — optional local judging, evidence, and operator review
- [`reference/concepts/`](reference/concepts/) — memory lifecycle, clearance & classification, RBAC/orgs/federation, consensus/confidence/decay

Each file carries a `Verified against … (commit …)` header. **Never document a feature that isn't in the code yet.**

---

## Conventions

- `docs/` is public, curated documentation. Internal drafts (whitepapers, announcements, figures) are kept out of version control via `.gitignore`.
- The machine-readable OpenAPI spec lives at [`../api/openapi.yaml`](../api/openapi.yaml) but has known drift; verify endpoint contracts in `reference/rest-api.md` before generating a client (see [`reference/INDEX.md`](reference/INDEX.md)).
