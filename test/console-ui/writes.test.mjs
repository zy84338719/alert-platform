import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { startServer, launchBrowser, newPage, gotoView } from "./harness.mjs";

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
async function until(check, label, timeoutMs = 8000) {
  const started = Date.now();
  for (;;) {
    if (await check()) return;
    if (Date.now() - started > timeoutMs) throw new Error("timed out waiting for " + label);
    await sleep(50);
  }
}
const toasts = (p) => p.locator("#toasts .toast-body").allInnerTexts();
const seen = async () => (await fetch(server.base + "/__state")).json();

// CSP is script-src 'self', which also drops inline event-handler attributes.
// Every operator action in the console used to be an onclick="..." string and
// was therefore dead in production: the click did nothing and said nothing.
// These cases press each one and require the request to reach the API.
const ACTIONS = [
  { view: "#/routes", act: "toggleRoute", method: "POST", path: "^/policies/v1/routes/[^/]+/set-enabled$" },
  { view: "#/channels", act: "toggleChannel", method: "POST", path: "^/channels/v1/[^/]+/set-enabled$" },
  { view: "#/silences", act: "revokeSil", method: "POST", path: "^/policies/v1/silences/[^/]+/revoke$" },
  { view: "#/rollouts", act: "rlPreview", method: "GET", path: "^/policies/v1/rollouts/[^/]+/preview$" },
  { view: "#/rollouts", act: "rlSet", method: "POST", path: "^/policies/v1/rollouts$" },
  { view: "#/quality", act: "qualityRollup", method: "POST", path: "^/policies/v1/quality/rollup$" },
];

for (const a of ACTIONS) {
  test("action " + a.act + " reaches the API", async () => {
    const p = await newPage(browser, server.base);
    await gotoView(p, server.base, a.view);
    const sel = "button[data-act=\"" + a.act + "\"]";
    await until(async () => (await p.locator(sel).count()) > 0, a.act + " button to render");
    await server.reset();
    await p.click(sel);
    await until(async () => {
      const s = await seen();
      const pool = a.method === "GET" ? s.requests : s.writes;
      return pool.some((r) => r.method === a.method && new RegExp(a.path).test(r.path));
    }, a.act + " to issue " + a.method + " " + a.path);
    await p.context().close();
    await server.reset();
  });
}

test("action rlClear confirms first, then promotes", async () => {
  const p = await newPage(browser, server.base);
  await gotoView(p, server.base, "#/rollouts");
  await until(async () => (await p.locator("button[data-act=\"rlClear\"]").count()) > 0, "rlClear button");
  await server.reset();
  await p.click("button[data-act=\"rlClear\"]");
  await p.waitForSelector("[data-yes]", { state: "visible" });
  await p.click("[data-yes]");
  await until(async () => {
    const s = await seen();
    return s.requests.some((r) => r.method === "DELETE" && /^\/policies\/v1\/rollouts\/[^/]+$/.test(r.path));
  }, "the DELETE that promotes");
  await p.context().close();
  await server.reset();
});

test("routes: a failed create reports the failure", async () => {
  const p = await newPage(browser, server.base);
  await gotoView(p, server.base, "#/routes");
  await server.setModes({ "/policies/v1/routes": "fail" });

  await p.fill('#nr textarea[name="matchers"]', "ns EQ prod");
  await p.click("#nr button.primary");
  await until(async () => (await toasts(p)).some((t) => t.includes("创建失败")), "a create failure toast");
  assert.match(await p.url(), /#\/routes/, "a failed create must not navigate away as if it worked");
  await p.context().close();
  await server.reset();
});

test("channels: a failed toggle reports the failure", async () => {
  const p = await newPage(browser, server.base);
  await gotoView(p, server.base, "#/channels");
  const channelId = await p.locator("button[data-act=\"toggleChannel\"]").first().getAttribute("data-id");
  await server.setModes({ ["/channels/v1/" + channelId + "/set-enabled"]: "fail" });

  await p.click("button[data-act=\"toggleChannel\"]");
  await until(async () => (await toasts(p)).some((t) => t.includes("更新失败")), "a toggle failure toast");
  await p.context().close();
  await server.reset();
});
