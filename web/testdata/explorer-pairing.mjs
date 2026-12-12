import { chromium, expect } from "@playwright/test";

const browser = await chromium.launch();
const errors = [];
async function open(url) {
  const page = await browser.newPage();
  page.setDefaultTimeout(8000);
  page.on("pageerror", (e) => errors.push(e.message));
  await page.addInitScript(() => {
    localStorage.setItem("sage-help-dismissed", "1");
    // Use the manual transfer UI. Never touch the system clipboard.
    Object.defineProperty(navigator, "clipboard", { value: undefined });
  });
  await page.goto(url, { waitUntil: "domcontentloaded" });
  await button(page, "Connect agent").click();
  await button(page, /Pair independent SAGE networks/).click();
  return page;
}
const button = (page, name) => page.getByRole("button", { name });
async function transfer(from, to) {
  await button(from, "Copy code instead").click();
  const value = await from
    .getByLabel("Connection code for manual copy")
    .inputValue();
  await button(to, /Paste a connection code/).click();
  await to.getByLabel("Paste a federation connection code").fill(value);
  await button(to, "Use this code").click();
}
async function compare(from, to, name) {
  const field = to.getByLabel("Type the number on their screen");
  await field.waitFor();
  const approve = button(to, name);
  await expect(approve).toBeDisabled();
  await field.fill(
    await from
      .locator(".fed-bigcode")
      .innerText()
      .then((text) => text.replace(/\s/g, "")),
  );
  await approve.click();
}
try {
  const host = await open(process.argv[2]);
  const guest = await open(process.argv[3]);
  await button(host, /Create a connection code/).click();
  await button(guest, /I have a connection code/).click();
  await button(host, "Show connection code").click();
  await transfer(host, guest);
  await transfer(guest, host);
  await host.getByText(/Waiting for their request/).waitFor();
  await button(guest, /They used my code/).click();
  await compare(guest, host, /Yes, they match/);
  await compare(host, guest, /Yes - connect/);
  for (const page of [host, guest]) {
    await button(page, "Explore federation").click();
    await expect(page.locator(".fed-conn-expand")).toHaveCount(1);
  }
  await host.locator(".fed-conn-expand").click();
  const revoke = button(host, "Revoke trust…");
  await revoke.click();
  const confirm = host.getByRole("alertdialog");
  await expect(confirm).toContainText("Memories already copied");
  await host.keyboard.press("Escape");
  await expect(confirm).toHaveCount(0);
  await expect(host.locator(".mx-federation")).toBeVisible();
  await expect(revoke).toBeFocused();
  await revoke.click();
  await confirm
    .getByRole("button", { name: "Revoke trust", exact: true })
    .click();
  await button(host, /Previous connections/).waitFor();
  await button(guest, /Previous connections/).waitFor({ timeout: 16000 });
  await expect(button(guest, /Previous connections/)).toHaveAttribute(
    "aria-expanded",
    "true",
  );
  await expect(
    guest.getByText("ended by the other SAGE", { exact: true }),
  ).toBeVisible();
  for (const page of [host, guest]) {
    await button(page, "Return to map").click();
    await expect(button(page, "Connect agent")).toBeFocused();
  }
  expect(errors).toEqual([]);
  console.log("PASS: pairing");
} finally {
  await browser.close();
}
