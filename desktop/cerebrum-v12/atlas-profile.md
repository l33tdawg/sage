# Brain view: browser motion profile

Run from the repository root on an idle machine with Playwright Chromium installed:

```sh
SAGE_ATLAS_PROFILE=1 node_modules/.bin/playwright test e2e/memory-explorer.spec.js --project=chromium --workers=1 -g 'atlas profile'
```

The fixture serves the explorer and its real brain mesh locally. The normal graph request is for 250 records. The second fixture deliberately returns 500 to stress the renderer. Each record links to earlier records at offsets 1, 4 and 11 where available. This exercises a dense point cloud with a few visible links per selection, not an all-to-all network.

## December 13, 2026

Headless Chromium 145.0.7632.6, viewport 1440 × 960, device scale 2, canvas 1600 × 764. Each row is one sample window. The first time is the 95th percentile of synchronous animation callback duration; the second is the 95th percentile of intervals between animation timestamps for frames drawing the surface. Both are milliseconds. The final column counts gaps over 25 ms across both sizes.

| Interaction | 250 records: callback / gap | 500 records: callback / gap | Gaps over 25 ms |
| --- | ---: | ---: | ---: |
| Repeated link flow | 0.1 / 10.3 | 0.2 / 10.3 | 0 |
| Change selection | 0.2 / 10.2 | 0.2 / 10.1 | 0 |
| Auto-rotate | 0.6 / 10.3 | 0.7 / 15.0 | 0 |
| Pointer drag | 0.6 / 10.3 | 0.7 / 10.3 | 0 |
| Zoom after drag | 1.1 / 16.7 | 0.7 / 15.2 | 1 (500 records) |
| Creation-time playback | 0.2 / 10.3 | 0.2 / 10.3 | 0 |

The initial baseline at `4ddfea3c` used the newest record throughout the camera tests and had no gaps above 25 ms. The final run also changes focus and therefore draws a different neighborhood. These short runs do not establish a speedup. The functional checks cover offscreen suspension, matching a painted point to a record, filtering without a selection change, and consistent travel for identical flicks at simulated 30, 60 and 120 Hz.

Callback time excludes asynchronous rasterization and display composition. Before switching the dashboard, repeat the interaction sequence in the installed Mac app on a Retina display. Record build, hardware, refresh rate and presented-frame intervals, then repeat with Reduce Motion and verify the camera settles and the selection remains accurate.
