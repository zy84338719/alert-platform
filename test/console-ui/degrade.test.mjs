import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { startServer, launchBrowser, newPage, gotoView, viewText } from "./harness.mjs";
import { fixtures } from "./fixtures.mjs";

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

// Every test opens its own page so a failed assertion cannot leak state (timers,
// scroll, session) into the next one.
async function page() {
  return newPage(browser, server.base);
}

const kpis = (p) => p.locator("#view .kpi-grid .kpi-value").allInnerTexts();

test("home: every KPI renders when all endpoints answer", async () => {
  const p = await page();
  await gotoView(p, server.base, "#/");
  await p.waitForSelector("#view .kpi-grid .kpi-value");
  assert.deepEqual(await kpis(p), ["12", "3", "2", "1", "2 异常"]);
  await p.context().close();
});

test("home: one failing endpoint degrades that block only", async () => {
  await server.setModes({ "/edge/v1/status": "fail" });
  const p = await page();
  await gotoView(p, server.base, "#/");
  await p.waitForSelector("#view .kpi-grid .kpi-value");
  assert.deepEqual(await kpis(p), ["12", "3", "2", "1", "2 异常"]);
  const text = await viewText(p);
  assert.match(text, /接口不可用/);
  assert.doesNotMatch(text, /加载失败/);
  await p.context().close();
  await server.reset();
});

test("system: edge down keeps the source inventory", async () => {
  await server.setModes({ "/edge/v1/status": "fail" });
  const p = await page();
  await gotoView(p, server.base, "#/system");
  const text = await viewText(p);
  assert.match(text, /k3s43-prometheus/);
  assert.match(text, /platform-rule-engine/);
  assert.match(text, /Edge 状态不可用/);
  assert.doesNotMatch(text, /加载失败/);
  await p.context().close();
  await server.reset();
});

test("system: sources down keeps the edge card", async () => {
  await server.setModes({ "/sources/v1": "fail" });
  const p = await page();
  await gotoView(p, server.base, "#/system");
  const text = await viewText(p);
  assert.match(text, /来源列表不可用/);
  assert.match(text, /Edge/);
  assert.doesNotMatch(text, /加载失败/);
  await p.context().close();
  await server.reset();
});

test("edges: edge down degrades the buffer columns, not the page", async () => {
  await server.setModes({ "/edge/v1/status": "fail" });
  const p = await page();
  await gotoView(p, server.base, "#/edges");
  const text = await viewText(p);
  assert.match(text, /Edge 缓冲水位.*不可用/);
  assert.match(text, /k3s43-prometheus/);
  assert.doesNotMatch(text, /加载失败/);
  await p.context().close();
  await server.reset();
});

test("edges: sources down is an explicit whole-view error (no stand-in data)", async () => {
  await server.setModes({ "/sources/v1": "fail" });
  const p = await page();
  await gotoView(p, server.base, "#/edges");
  assert.match(await viewText(p), /加载失败/);
  await p.context().close();
  await server.reset();
});

test("routes: channels down keeps the route list and explains the empty picker", async () => {
  await server.setModes({ "/channels/v1": "fail" });
  const p = await page();
  await gotoView(p, server.base, "#/routes");
  assert.match(await viewText(p), /ns EQ prod/);
  const opts = await p.locator('select[name="channel"] option').allInnerTexts();
  assert.match(opts.join(" "), /渠道列表不可用/);
  assert.doesNotMatch(await viewText(p), /加载失败/);
  await p.context().close();
  await server.reset();
});

test("quality: noise down keeps the daily rollup", async () => {
  await server.setModes({ "/policies/v1/quality/noise": "fail" });
  const p = await page();
  await gotoView(p, server.base, "#/quality");
  const text = await viewText(p);
  assert.match(text, /降噪对比不可用/);
  assert.match(text, /2026-12-08/);
  await p.context().close();
  await server.reset();
});

test("governance: an unavailable picker is not shown as an empty one", async () => {
  await server.setModes({ "/policies/v1/routes": "fail" });
  const p = await page();
  await gotoView(p, server.base, "#/governance");
  let opts = await p.locator("#gv-object option").allInnerTexts();
  assert.match(opts.join(" "), /路由列表不可用/);
  await p.context().close();

  await server.reset();
  await server.setModes({ "/policies/v1/routes": "empty" });
  const p2 = await page();
  await gotoView(p2, server.base, "#/governance");
  opts = await p2.locator("#gv-object option").allInnerTexts();
  assert.match(opts.join(" "), /当前没有可查的路由/);
  await p2.context().close();
  await server.reset();
});

test("alert detail: timeline down keeps the alert body", async () => {
  const id = "11111111-1111-1111-1111-111111111111";
  await server.setModes({ ["/alerts/v1/" + id + "/transitions"]: "fail" });
  const p = await page();
  await gotoView(p, server.base, "#/alerts/" + id);
  const text = await viewText(p);
  assert.match(text, /HighCPU/);
  assert.match(text, /时间线不可用/);
  assert.doesNotMatch(text, /加载失败/);
  await p.context().close();
  await server.reset();
});

test("notifications: 200 rows are windowed, and the last one is reachable", async () => {
  const p = await page();
  await gotoView(p, server.base, "#/notifications");
  await p.selectOption('#nf select[name="limit"]', { label: "200" });
  await p.click("#nf button.primary");
  await p.waitForFunction(() => {
    const f = document.querySelector("#nlist p.muted");
    return f && f.textContent.indexOf("200") >= 0;
  }, null, { timeout: 15000 });
  const rendered = await p.locator("#nlist tbody tr:not(.vspacer)").count();
  assert.ok(rendered > 0 && rendered < 60, "windowed render, got " + rendered);
  await p.evaluate(() => {
    const w = document.querySelector("#nlist .table-wrap");
    w.scrollTop = w.scrollHeight;
  });
  await p.waitForTimeout(600);
  await p.evaluate(() => {
    const w = document.querySelector("#nlist .table-wrap");
    w.scrollTop = w.scrollHeight;
  });
  await p.waitForTimeout(600);
  const tasks = fixtures["/notifications/v1"].tasks;
  const lastExpected = tasks[tasks.length - 1].created_at;
  const last = await p.locator("#nlist tbody tr:not(.vspacer)").last().innerText();
  assert.ok(last.includes(lastExpected), "last fixture row (" + lastExpected + ") should be reachable, got: " + last.slice(0, 40));
  await p.context().close();
});

test("styles that used to be inline still apply under the real CSP", async () => {
  const p = await page();
  await gotoView(p, server.base, "#/notifications");
  const ws = await p.locator("#nlist tbody tr:not(.vspacer) td.cell-msg").first()
    .evaluate((el) => getComputedStyle(el).whiteSpace);
  assert.equal(ws, "nowrap", "cell-msg must win: inline styles are dropped by the CSP");
  await p.context().close();
});
