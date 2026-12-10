import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { startServer, launchBrowser, newPage, gotoView, viewText } from "./harness.mjs";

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
async function until(check, label, timeoutMs = 10000) {
  const started = Date.now();
  for (;;) {
    if (await check()) return;
    if (Date.now() - started > timeoutMs) throw new Error("timed out waiting for " + label);
    await sleep(50);
  }
}
const seen = async () => (await fetch(server.base + "/__state")).json();

test("alerts: the state filter is sent to the API and re-renders the list", async () => {
  const p = await newPage(browser, server.base);
  await gotoView(p, server.base, "#/alerts");
  await server.reset();

  await p.selectOption('#f select[name="state"]', "firing");
  await p.click("#f button.primary");
  await until(async () => {
    const s = await seen();
    return s.requests.some((r) => r.path === "/alerts/v1" && r.query.includes("state=firing"));
  }, "the query to carry state=firing");

  assert.match(await viewText(p), /HighCPU|DiskFull/);
  await p.context().close();
  await server.reset();
});

test("alerts: paging walks forward and back", async () => {
  const p = await newPage(browser, server.base);
  await gotoView(p, server.base, "#/alerts");

  assert.equal(await p.locator("#prev").isDisabled(), true, "first page has no previous");
  assert.equal(await p.locator("#next").isDisabled(), false, "a next_page_token enables 下一页");
  assert.match(await p.locator("#alist .pager").innerText(), /第 1 \/ 2 页/);

  await p.click("#next");
  await until(async () => (await viewText(p)).includes("OldAlert"), "page 2 rows");
  assert.match(await p.locator("#alist .pager").innerText(), /第 2 \/ 2 页/);
  assert.equal(await p.locator("#prev").isDisabled(), false);

  await p.click("#prev");
  await until(async () => (await viewText(p)).includes("HighCPU"), "page 1 rows again");
  assert.match(await p.locator("#alist .pager").innerText(), /第 1 \/ 2 页/);
  await p.context().close();
});

test("notifications: only failed rows offer 重发, and it posts the right task", async () => {
  const p = await newPage(browser, server.base);
  await gotoView(p, server.base, "#/notifications");

  // Fixture: task-000 is failed, everything else is sent.
  await until(async () => (await p.locator("#nlist button[data-replay]").count()) === 1, "exactly one replay button");
  assert.equal(await p.locator("#nlist button[data-replay]").first().getAttribute("data-replay"), "task-000");

  await server.reset();
  await p.click("#nlist button[data-replay]");
  await until(async () => {
    const s = await seen();
    return s.writes.some((w) => w.method === "POST" && w.path === "/notifications/v1/task-000/replay");
  }, "the replay POST");

  const s = await seen();
  const w = s.writes.find((x) => x.method === "POST");
  assert.equal(w.path, "/notifications/v1/task-000/replay");
  await p.context().close();
  await server.reset();
});

test("audit: the keyword filter narrows rows client-side", async () => {
  const p = await newPage(browser, server.base);
  await gotoView(p, server.base, "#/audit");

  await until(async () => (await p.locator("#alist tbody tr").count()) >= 1, "the audit row");
  const before = await seen();

  await p.fill("#akw", "zzz-no-match");
  await until(async () => (await viewText(p)).includes("无匹配审计记录"), "the empty-state row");

  await p.fill("#akw", "rule");
  await until(async () => (await viewText(p)).includes("rule.create"), "the matching row back");

  // Filtering is client-side: it must not hit the API again.
  const after = await seen();
  assert.equal(after.requests.length, before.requests.length, "client-side filter must not refetch");
  await p.context().close();
});
