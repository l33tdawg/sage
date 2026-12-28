// Compare matching repetitions within each fresh profile pair, never a
// difference of percentiles. These are DOM response times, not presentation.
import { readFileSync } from "node:fs";

const rows = readFileSync(process.argv[2] || 0, "utf8")
  .trim()
  .split("\n")
  .map((line) => JSON.parse(line));
if (rows.length !== 6) throw Error("Expected three pairs of navigation runs");
const p95 = (values) =>
  values.toSorted((a, b) => a - b)[Math.ceil(values.length * 0.95) - 1];
let browser;
for (let i = 0; i < rows.length; i += 2) {
  const pair = rows.slice(i, i + 2);
  const [mac, web] = i === 2 ? pair.reverse() : pair;
  if (
    mac.engine !== "WKWebView" ||
    !/^Chromium [0-9.]+$/.test(web.engine) ||
    (browser && web.engine !== browser)
  )
    throw Error(
      "Expected Mac/browser, browser/Mac, Mac/browser using one browser version",
    );
  browser = web.engine;
  for (const action of ["domains", "back"]) {
    const native = mac[action],
      reference = web[action];
    for (const times of [native, reference]) {
      if (
        !Array.isArray(times) ||
        times.length !== 25 ||
        !times.every((ms) => Number.isFinite(ms) && ms > 0)
      )
        throw Error("Incomplete timing series for " + action);
    }
    const overhead = native.map((ms, j) => ms - reference[j]);
    const pass = p95(native) <= 100 && p95(overhead) <= 25;
    console.log(
      JSON.stringify({
        batch: i / 2 + 1,
        action,
        nativeP95: p95(native),
        browserP95: p95(reference),
        overheadP95: p95(overhead),
        pass,
        nativeMax: Math.max(...native),
        browserMax: Math.max(...reference),
        overheadMax: Math.max(...overhead),
      }),
    );
    if (!pass) process.exitCode = 1;
  }
}
