// Run the same browser journey on the embedded Go fixture without a GUI.
// This is a separate test, not a substitute for WKWebView acceptance.
import { chromium } from "@playwright/test";
import { readFile } from "node:fs/promises";

const browser = await chromium.launch();
try {
  const page = await browser.newPage({
    viewport: { width: 1180, height: 780 },
  });
  await page.addInitScript(() =>
    localStorage.setItem("sage-help-dismissed", "1"),
  );
  const result = new Promise((resolve, reject) => {
    page.on("pageerror", reject);
    page.on("console", (message) => {
      const text = message.text();
      if (!text.startsWith("journey: ")) return;
      const step = text.slice(9);
      console.log(step);
      if (step.startsWith("PASS:")) resolve();
      if (step.startsWith("FAIL:")) reject(new Error(step));
    });
  });
  // Install on each document so the journey can verify a real reload.
  const journey = await readFile(
    new URL("./explorer.js", import.meta.url),
    "utf8",
  );
  await page.addInitScript({
    content: `
    if (window === top) {
    window.reportExplorer = (text) => console.log("journey: " + text);
    document.addEventListener("DOMContentLoaded", () => {
      ${journey}
    }, {once:true});
    }
  `,
  });
  await page.goto(process.argv[2], { waitUntil: "domcontentloaded" });
  await result;
} finally {
  await browser.close();
}
