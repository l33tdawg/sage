# Test surfaces and CI evidence

A green CI run verifies the commands wired in `.github/workflows/ci.yml`; it does not establish that every manual suite or benchmark ran.

| Surface | CI coverage | Prerequisites and limits |
|---|---|---|
| Default Go tests and selected race checks | `Test Suite` / `Test Race`, combined by required `Test` | Excludes files behind `integration`/`byzantine` build tags |
| Frontend static/contract tests | `npm test` | Node 24 |
| Browser fixtures | `npm run test:e2e:fixtures` (Chromium) | Playwright supplies static files and API responses. Run the same cases in WebKit on a Mac before a desktop release. |
| Retrieval benchmark protocol | `python -m unittest discover -s bench -p 'test_*.py' -v` | Pinned httpx/PyNaCl; signed in-process fake transport, no SAGE node, model service, dataset download or paid API |
| Byzantine network tests | Existing CI `Byzantine Fault Tests` | Disposable CI-owned 4-validator Docker/PostgreSQL network; build tag `byzantine` |
| App-v20/app-v28 fault evidence | Existing required fault-gate workflow | Dedicated subprocess/real CometBFT+ABCI harnesses; see their workflow and reference documents |
| Ordinary Go integration tests | Manual legacy surface; **not** wired into CI | Build tag `integration`; 4 validators plus PostgreSQL and applicable TLS fixtures |
| Legacy browser dashboard tests | Manual legacy surface; **not** wired into CI | Disposable isolated deployment at hardcoded `http://localhost:8080`, seeded state and appropriate dashboard authentication |
| LongMemEval/LoCoMo quality runs | Manual, **not** CI | See [benchmark protocol and reproducibility](../bench/REPRODUCIBILITY.md); persistent writes, semantic models, and optional paid expansion |

## Serverless browser fixtures

```bash
npm ci
npx playwright install chromium
npm run test:e2e:fixtures
npm run test:e2e:fixtures -- --list
```

On macOS, also check WebKit. The default Mac keyboard settings can skip controls that Chromium reaches with Tab. Keep those settings unchanged for the check.

```bash
npx playwright install webkit
npm run test:e2e:webkit
```

Both commands run the [same isolated specs](../playwright.fixtures.config.js), including startup, recovery, import, sharing, updates and keyboard navigation. Append `-- --list` to see the cases. CI installs Chromium and its system dependencies. WebKit here is Playwright's engine; the installed app still needs native keyboard, VoiceOver and window restoration checks. Fixtures do not exercise a live node.

## Legacy suites

The default Playwright config includes five legacy specs for agent identity, bulk operations, the dashboard, governance and networking. To compare the complete list with the isolated list, use `npx playwright test --list` and `npm run test:e2e:fixtures -- --list`. The default config has no `webServer`; a bare `npx playwright test` does not provision a deployment.

The 191 legacy tests hardcode localhost:8080 and assume particular populated dashboard/network state. They are not certified against the current locked-dashboard/authentication or app-v23 ordinary-agent behavior. Do not run them against a personal/shared node. A dedicated disposable VM/container environment must provide their exact loopback port, fixture data, auth state and (where required) 4-validator/PostgreSQL/TLS deployment. Wiring these tests into CI requires modern fixtures and explicit auth/port isolation first; passing the isolated browser fixtures does not verify them.

`make integration` runs the ordinary tagged integration surface (25 `Test...` declarations at this change). Its helpers can skip when a network is absent; a green skip is not evidence of a running network. Some tests still sign without the modern nonce, and two block-production assertions wait for height growth without submitting work. Current SAGE deliberately mints no idle heartbeat blocks, so those assertions need modernization before ordinary integration becomes a reliable CI gate. See [idle block production](../docs/reference/concepts/block-production-and-idle.md).

The existing Byzantine job and dedicated consensus fault gates provide network evidence, but they do not run the ordinary integration directory. Use a fresh disposable environment for manual network work; never clean or recreate an existing personal node to satisfy these suites. The determinism harness has its own isolated Compose project/ports and configurable test selection; see `deploy/scripts/run-determinism.sh` rather than assuming ordinary integration is covered by the fault workflows.
