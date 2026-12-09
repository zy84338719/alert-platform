import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { startServer, launchBrowser, newBarePage, submitLogin, login, gotoView, TEST_TOKEN } from "./harness.mjs";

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

const api = async () => (await fetch(server.base + "/__state")).json();
const ssLen = (p) => p.evaluate(() => {
  const v = sessionStorage.getItem("ap_token");
  return v ? v.length : 0;
});
const openConsole = (p) => p.goto(server.base + "/console", { waitUntil: "domcontentloaded" });
const loginError = async (p) => {
  await p.waitForFunction(() => document.getElementById("login-error").textContent.trim().length > 0, null, { timeout: 10000 });
  return p.locator("#login-error").innerText();
};

test("login: an empty submit is refused before anything is sent", async () => {
  const p = await newBarePage(browser);
  await openConsole(p);
  const before = await api();
  await p.locator("#login button[type=submit]").click();
  assert.match(await loginError(p), /输入框是空的/);
  assert.equal(await ssLen(p), 0, "nothing may be stored without a token");
  const after = await api();
  assert.equal(after.authorized, before.authorized, "an empty submit must not call the API");
  await p.context().close();
});

test("login: a wrong 48-hex token is rejected with 401 and its length reported", async () => {
  const p = await newBarePage(browser);
  await openConsole(p);
  await submitLogin(p, "f".repeat(48));
  const err = await loginError(p);
  assert.match(err, /登录失败/);
  assert.match(err, /401/);
  assert.match(err, /本次提交 48 位/, "the message must state what was submitted");
  assert.equal(await ssLen(p), 0, "a rejected token must not be persisted");
  await p.context().close();
});

test("login: a short token reports its actual length", async () => {
  const p = await newBarePage(browser);
  await openConsole(p);
  await submitLogin(p, "abc");
  assert.match(await loginError(p), /本次提交 3 位/);
  assert.equal(await ssLen(p), 0);
  await p.context().close();
});

test("login: the accepted token logs in and survives a reload", async () => {
  const p = await newBarePage(browser);
  await login(p, server.base);
  assert.match(await p.locator("#whoami").innerText(), /已登录/);
  assert.equal(await ssLen(p), 48, "a successful login stores the token");
  assert.equal((await p.locator("#login-error").innerText()).trim(), "");

  await p.reload({ waitUntil: "domcontentloaded" });
  await p.waitForFunction(() => {
    const w = document.getElementById("whoami");
    return !!(w && w.textContent.trim().length > 0);
  }, null, { timeout: 15000 });
  assert.match(await p.locator("#whoami").innerText(), /已登录/, "session must be restored on load");
  assert.equal(await ssLen(p), 48);

  // The restored session must still open views (it is not just a painted label).
  await gotoView(p, server.base, "#/alerts");
  assert.match(await p.locator("#view").innerText(), /HighCPU|DiskFull/);
  await p.context().close();
});

test("login: the token the form produced is the one that reaches the API", async () => {
  await server.reset(); // clear counters so "nothing authorized yet" is meaningful
  const p = await newBarePage(browser);
  await openConsole(p);
  // On boot whoami() returns early without a token, so nothing is authorized yet.
  const before = await api();
  assert.equal(before.lastAuthLen, 0);

  await submitLogin(p, TEST_TOKEN);
  await p.waitForFunction(() => document.getElementById("whoami").textContent.trim().length > 0, null, { timeout: 15000 });
  const after = await api();
  assert.ok(after.authorized > before.authorized, "the login probe must be authorized");
  assert.equal(after.lastAuthLen, 48, "the API saw a 48-character bearer from the form");
  await p.context().close();
});
