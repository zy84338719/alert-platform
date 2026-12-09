import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { startServer, launchBrowser, newBarePage, newPage } from "./harness.mjs";

let server;
let browser;

before(async () => {
  server = await startServer();
  browser = await launchBrowser();
});

after(async () => {
  if (browser) await browser.close();
  if (server) await server.close();
});

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// With page.clock installed the page's own timers are frozen, so Playwright's
// waitFor* helpers (which poll inside the page) cannot be used: poll from Node
// instead and read the DOM with evaluate.
async function until(check, label, timeoutMs = 10000) {
  const started = Date.now();
  for (;;) {
    if (await check()) return;
    if (Date.now() - started > timeoutMs) throw new Error("timed out waiting for " + label);
    await sleep(50);
  }
}

const theme = (p) => p.evaluate(() => document.documentElement.getAttribute("data-theme"));
const topbar = (p) => p.evaluate(() => ({
  text: document.getElementById("refresh-text").textContent,
  pulse: document.getElementById("pulse").className,
}));

test("theme: with nothing stored the shell follows the OS preference", async () => {
  for (const scheme of ["dark", "light"]) {
    const p = await newBarePage(browser, { colorScheme: scheme });
    await p.goto(server.base + "/console", { waitUntil: "domcontentloaded" });
    await p.waitForSelector("#token", { state: "attached" });
    // The bootstrap runs before first paint; if it were blocked (the CSP used to
    // drop inline scripts) data-theme would stay at the hard-coded "light".
    assert.equal(await theme(p), scheme, "OS " + scheme + " must win when nothing is stored");
    await p.context().close();
  }
});

test("theme: an explicit choice survives a reload", async () => {
  const p = await newBarePage(browser, { colorScheme: "light" });
  await p.goto(server.base + "/console", { waitUntil: "domcontentloaded" });
  await p.waitForSelector("#theme-toggle", { state: "visible" });
  assert.equal(await theme(p), "light");
  await p.click("#theme-toggle");
  assert.equal(await theme(p), "dark");
  assert.equal(await p.evaluate(() => localStorage.getItem("ap_theme")), "dark");
  await p.reload({ waitUntil: "domcontentloaded" });
  await p.waitForSelector("#token", { state: "attached" });
  assert.equal(await theme(p), "dark", "the stored choice must win over the OS");
  await p.context().close();
});

// Re-render the view under the frozen clock so its interval is created on the
// patched timers (an interval created before clock.install would not be driven).
async function homeUnderFrozenClock(browser) {
  const p = await newPage(browser, server.base); // real form login, real timers
  await p.clock.install();
  await p.evaluate(() => { location.hash = "#/alerts"; });
  await until(async () => (await p.evaluate(() => document.getElementById("view").innerText.length > 5)), "alerts view");
  await p.evaluate(() => { location.hash = "#/"; });
  await until(async () => (await p.evaluate(() => document.querySelectorAll("#view .kpi-grid .card").length)) === 5, "home cards");
  return p;
}

test("auto-refresh: a healthy poll advances the timestamp and keeps the live dot", async () => {
  const p = await homeUnderFrozenClock(browser);
  const before = await topbar(p);
  assert.match(before.text, /^更新于 /);
  assert.match(before.pulse, /\bon\b/, "a healthy feed shows the live dot");

  await p.clock.fastForward(31000);
  await until(async () => (await topbar(p)).text !== before.text, "the timestamp to advance");
  const after = await topbar(p);
  assert.match(after.text, /^更新于 /);
  assert.match(after.pulse, /\bon\b/);
  await p.context().close();
});

test("auto-refresh: a failing poll keeps the last success time and drops the live dot", async () => {
  const p = await homeUnderFrozenClock(browser);
  const healthy = await topbar(p);
  assert.match(healthy.text, /^更新于 /);

  // Home polls the trends (metrics) and the distribution (alerts) together; only
  // when both fail is the refresh reported as failed.
  await server.setModes({ "/metrics/v1/query": "fail", "/alerts/v1": "fail" });
  await p.clock.fastForward(31000);
  await until(async () => (await topbar(p)).text.indexOf("刷新失败") >= 0, "the failure to surface");

  const failed = await topbar(p);
  assert.match(failed.text, /刷新失败 · 上次成功 \d{2}:\d{2}:\d{2}/,
    "the last success time must stay visible: " + failed.text);
  assert.doesNotMatch(failed.pulse, /\bon\b/, "a broken feed must not look live");

  // Recovery clears the failure without a reload.
  await server.reset();
  await p.clock.fastForward(31000);
  await until(async () => (await topbar(p)).text.indexOf("更新于") === 0, "recovery");
  const recovered = await topbar(p);
  assert.match(recovered.pulse, /\bon\b/);
  await p.context().close();
});
