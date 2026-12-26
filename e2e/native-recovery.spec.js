import { test, expect } from "@playwright/test";
import { pathToFileURL } from "node:url";

const pageURL = pathToFileURL("desktop/sage-shell/ui/index.html");

test("offline recovery follows state changes and keeps help keyboard accessible", async ({
  page,
  context,
}) => {
  await page.setViewportSize({ width: 320, height: 480 });
  await page.emulateMedia({ reducedMotion: "reduce", colorScheme: "dark" });
  const requests = [];
  page.on("request", (r) => {
    if (!r.url().startsWith("file:")) requests.push(r.url());
  });
  await context.setOffline(true);
  await page.goto(pageURL.href);
  const heading = page.getByRole("heading", { level: 1 });
  await expect(heading).toHaveText("Connecting to SAGE");
  await page.evaluate(() => { location.hash = "dashboard-delayed"; });
  await expect(heading).toHaveText("The dashboard hasn’t opened");
  await expect(heading).toBeFocused();
  const retry = page.getByRole("link", { name: "Try opening the dashboard again" });
  await page.keyboard.press("Tab");
  await expect(retry).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(page.locator("#support summary")).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(retry).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(heading).toHaveText("Connecting to SAGE");
  await expect(heading).toBeFocused();
  for (const [state, title] of [
    ["slow-start", "SAGE is taking longer to start"],
    ["unavailable", "Waiting for SAGE to reconnect"],
    ["retrying", "SAGE stopped unexpectedly"],
    ["exhausted", "SAGE keeps stopping"],
    ["failed", "SAGE couldn’t finish starting"],
    ["locked", "Your memory vault is locked"],
    ["draining", "SAGE is finishing work"],
    ["version-mismatch", "This app doesn’t support the running version of SAGE"],
    ["incompatible", "This app can’t open your dashboard"],
  ]) {
    await page.evaluate((value) => {
      location.hash = value;
    }, state);
    await expect(heading).toHaveText(title);
    await expect(heading).toBeFocused();
    await expect(page).toHaveTitle(title + " · SAGE");
    if (state === "slow-start" || state === "unavailable")
      await expect(page.locator("#" + state)).toContainText("Don’t start a second copy.");
    if (state === "unavailable")
      await expect(page.locator("#" + state)).toContainText(
        "quit this app and open it again once",
      );
    if (state === "exhausted")
      await expect(page.locator("#" + state)).toContainText(
        "quit and reopen it once to try again",
      );
    if (state === "version-mismatch") {
      await expect(page.locator("#version-mismatch")).toContainText("Don’t start a second copy");
      await expect(page.locator("#version-mismatch")).toContainText("ask them for the matching app");
      await expect(page.locator("#support")).toBeHidden();
    }
    // The v12 native shell has no custom Dock menu. Recovery copy must describe
    // the Tauri app's actual lifecycle rather than the retired Swift Dock app.
    await expect(page.locator("main")).not.toContainText(
      /right-click the SAGE icon|Start SAGE|Stop SAGE|Show Log|Quit Dock App Only|SAGE is running outside this app/,
    );
    await expect(page.locator("details[open], input, a:visible")).toHaveCount(
      0,
    );
    if (
      ["slow-start", "unavailable", "failed", "locked", "retrying", "exhausted"].includes(
        state,
      )
    ) {
      await page.keyboard.press("Tab");
      await expect(page.locator("summary:visible")).toBeFocused();
      await page.keyboard.press("Enter");
      if (state === "slow-start") {
        await expect(page.locator("#support p").first()).toBeHidden();
      }
      await expect(page.locator("details[open]")).toContainText(
        state === "locked"
          ? "Use recovery key"
          : state === "retrying"
            ? "2, 4 and then 8 seconds"
            : "Go to Folder",
      );
    }
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
  }
  expect(requests).toEqual([]);
});

test("a supplied browser option is visible only on the compatibility page", async ({
  page,
}) => {
  const url = new URL(pageURL);
  const destination = "http://127.0.0.1:41234/ui/";
  url.searchParams.set("browser", destination);
  url.hash = "incompatible";
  await page.goto(url.href);
  const link = page.getByRole("link", {
    name: "Open CEREBRUM in your browser",
  });
  await expect(page.getByRole("heading", { level: 1 })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(link).toBeFocused();
  await expect(link).toHaveAttribute("href", destination);
  await page.evaluate(() => { location.hash = "version-mismatch"; });
  await expect(page.locator("#version-mismatch-title")).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(link).toBeFocused();
  await expect(link).toHaveAttribute("href", destination);
  await page.evaluate(() => {
    location.hash = "locked";
  });
  await expect(link).toHaveCount(0);
  await expect(page.locator("#locked")).toContainText(
    "enter your vault passphrase on the SAGE is Encrypted screen",
  );
  await expect(page.locator("#locked")).toContainText(
    "quit and reopen the SAGE app once",
  );
});

test("increased contrast uses explicit light and dark recovery palettes", async ({
  page,
}) => {
  await page.emulateMedia({
    colorScheme: "light",
    contrast: "more",
    reducedMotion: "reduce",
  });
  await page.goto(pageURL.href);
  const readPalette = () =>
    page.evaluate(() => {
      const root = getComputedStyle(document.documentElement);
      const panel = getComputedStyle(document.querySelector(".state"));
      return {
        background: root.backgroundColor,
        color: root.color,
        border: root.getPropertyValue("--border").trim(),
        accent: root.getPropertyValue("--accent").trim(),
        panel: panel.backgroundColor,
      };
    });
  await expect.poll(readPalette).toEqual({
    background: "rgb(255, 255, 255)",
    color: "rgb(0, 0, 0)",
    border: "#475569",
    accent: "#004c66",
    panel: "rgb(255, 255, 255)",
  });
  await page.emulateMedia({
    colorScheme: "dark",
    contrast: "more",
    reducedMotion: "reduce",
  });
  await expect.poll(readPalette).toEqual({
    background: "rgb(0, 0, 0)",
    color: "rgb(255, 255, 255)",
    border: "#cbd5e1",
    accent: "#67e8f9",
    panel: "rgb(0, 0, 0)",
  });
});
