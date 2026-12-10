// Test harness for the embedded console: serves the repo's real console files
// and a programmable stub of the platform API, then drives them in Chromium.
//
// Why a stub API: the browser tests must run in CI with no cluster, no token and
// no network. Why the real files: the point is to test what ships, so index.html
// / app.js / theme.js / style.css are read from internal/.../console/ verbatim.
//
// The CSP header is sent exactly like the platform does, so a regression that
// reintroduces an inline <script> or style attribute fails here the same way it
// fails in production.
import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright-core";
import { fixtures, alertDetail, transitions } from "./fixtures.mjs";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const CONSOLE_DIR = path.resolve(HERE, "../../internal/adapter/inbound/http/console");

// The one token the stub accepts. Tests log in through the real form with it, so
// nothing seeds sessionStorage behind the app's back.
export const TEST_TOKEN = "ab".repeat(24);

export const CSP =
  "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; " +
  "connect-src 'self'; font-src 'self'; object-src 'none'; base-uri 'none'; " +
  "form-action 'self'; frame-ancestors 'none'";

const CONTENT_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
};

// Recursively blank every array, so a test can ask "what does this view look
// like when the endpoint succeeds but returns nothing?" without new fixtures.
function emptied(value) {
  if (Array.isArray(value)) return [];
  if (value && typeof value === "object") {
    const out = {};
    for (const [k, v] of Object.entries(value)) out[k] = emptied(v);
    return out;
  }
  return value;
}

function fixtureFor(pathname, params) {
  // Query-aware where the console relies on server-side filtering: the home
  // dashboard reads total_estimate for the critical subset, and counts failed
  // notifications and open incidents from filtered lists.
  if (pathname === "/alerts/v1") {
    if (params.get("severity") === "SEVERITY_CRITICAL") {
      return { alerts: [fixtures["/alerts/v1"].alerts[1]], total_estimate: 3 };
    }
    // The list view asks for 25 per page; give it a second page so paging can be
    // tested. The dashboard asks for 1 (whoami) and 200 (distribution), which
    // keep the small fixture.
    const size = params.get("page_size");
    if (size === "25" || size === null) {
      if (params.get("page_token") === "page2") return fixtures["/alerts/v1/page2"];
      return {
        alerts: fixtures["/alerts/v1"].alerts,
        total_estimate: 30,
        next_page_token: "page2",
      };
    }
    return fixtures["/alerts/v1"];
  }
  if (/^\/alerts\/v1\/[^/]+\/transitions$/.test(pathname)) return transitions;
  if (/^\/alerts\/v1\/[^/]+$/.test(pathname)) return alertDetail;
  if (pathname === "/notifications/v1") {
    const all = fixtures["/notifications/v1"];
    const st = params.get("status");
    return st ? { tasks: all.tasks.filter((t) => t.status === st) } : all;
  }
  if (pathname === "/incidents/v1") {
    const all = fixtures["/incidents/v1"];
    const st = params.get("status");
    return st ? { incidents: all.incidents.filter((i) => i.status === st) } : all;
  }
  return fixtures[pathname];
}

export async function startServer() {
  const modes = new Map(); // pathname -> "fail" | "empty"
  // What the API actually saw, so tests can prove the token reached the wire.
  const seen = { authorized: 0, rejected: 0, lastAuthLen: 0, requests: [], writes: [] };

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url, "http://127.0.0.1");
    const pathname = url.pathname;
    const sendJSON = (code, body) => {
      res.writeHead(code, { "content-type": "application/json", "cache-control": "no-store" });
      res.end(JSON.stringify(body));
    };

    if (pathname === "/__mode" && req.method === "POST") {
      const chunks = [];
      for await (const c of req) chunks.push(c);
      const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
      for (const [p, mode] of Object.entries(body)) modes.set(p, mode);
      return sendJSON(200, { ok: true });
    }
    if (pathname === "/__reset") {
      modes.clear();
      // Also zero the observed-auth counters: they are server-wide state, and a
      // test that asserts "nothing was authorized yet" needs a clean slate.
      seen.authorized = 0;
      seen.rejected = 0;
      seen.lastAuthLen = 0;
      // Also drop the recorded calls: they are capped, and a stale full bucket
      // silently stops recording (which reads as "the action did nothing").
      seen.requests.length = 0;
      seen.writes.length = 0;
      return sendJSON(200, { ok: true });
    }
    if (pathname === "/__state") {
      return sendJSON(200, seen);
    }

    if (pathname === "/" || pathname === "/console") {
      const html = fs.readFileSync(path.join(CONSOLE_DIR, "index.html"));
      res.writeHead(200, {
        "content-type": CONTENT_TYPES[".html"],
        "cache-control": "no-store",
        "content-security-policy": CSP,
      });
      return res.end(html);
    }
    if (pathname.startsWith("/console/")) {
      const name = pathname.slice("/console/".length);
      const file = path.join(CONSOLE_DIR, name);
      if (!file.startsWith(CONSOLE_DIR) || !fs.existsSync(file)) {
        res.writeHead(404);
        return res.end("not found");
      }
      const ext = path.extname(file);
      res.writeHead(200, {
        "content-type": CONTENT_TYPES[ext] || "application/octet-stream",
        "cache-control": "no-store",
        "content-security-policy": CSP,
      });
      return res.end(fs.readFileSync(file));
    }

    // /version is unauthenticated on the platform (the footer reads it before
    // login), everything else needs the token the form produced.
    if (pathname === "/version") {
      return sendJSON(200, { code: 0, data: fixtures["/version"], message: "success" });
    }

    // Record what the console asked for, so tests can assert on filters and
    // writes instead of only on rendered text.
    const entry = { method: req.method, path: pathname, query: url.search };
    if (req.method === "POST") seen.writes.push(entry);
    else if (seen.requests.length < 40) seen.requests.push(entry);

    if (req.method === "POST") {
      // Mutations are accepted and recorded; the tests assert on what was sent.
      const chunks = [];
      for await (const c of req) chunks.push(c);
      const raw = Buffer.concat(chunks).toString("utf8");
      seen.writes[seen.writes.length - 1].body = raw ? JSON.parse(raw) : null;
      seen.authorized += 1;
      if (modes.get(pathname) === "fail") {
        return sendJSON(500, { code: 50000, data: null, message: "forced failure: " + pathname });
      }
      return sendJSON(200, { code: 0, data: {}, message: "success" });
    }

    const auth = String(req.headers.authorization || "");
    const tokenOK = auth === "Bearer " + TEST_TOKEN;
    seen.lastAuthLen = auth.startsWith("Bearer ") ? auth.length - 7 : 0;
    if (!tokenOK) {
      seen.rejected += 1;
      return sendJSON(401, { code: 40101, data: null, message: "authentication required" });
    }
    seen.authorized += 1;

    const mode = modes.get(pathname);
    if (mode === "fail") {
      return sendJSON(500, { code: 50000, data: null, message: "forced failure: " + pathname });
    }
    let body = fixtureFor(pathname, url.searchParams);
    if (body === undefined) {
      return sendJSON(404, { code: 40400, data: null, message: "no fixture for " + pathname });
    }
    if (mode === "empty") body = emptied(body);
    return sendJSON(200, { code: 0, data: body, message: "success" });
  });

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const base = "http://127.0.0.1:" + server.address().port;

  return {
    base,
    async setModes(obj) {
      await fetch(base + "/__mode", { method: "POST", body: JSON.stringify(obj) });
    },
    async reset() {
      await fetch(base + "/__reset");
    },
    async close() {
      await new Promise((r) => server.close(r));
    },
  };
}

export async function launchBrowser() {
  // Locally Playwright finds its cached Chromium; CI installs it via
  // "npx playwright install chromium". CHROME_PATH allows a system browser.
  return chromium.launch({
    executablePath: process.env.CHROME_PATH || undefined,
    args: ["--no-sandbox"],
  });
}

// A page that is NOT logged in: the login form has to do it.
export async function newBarePage(browser, contextOptions = {}) {
  const context = await browser.newContext(contextOptions);
  return context.newPage();
}

// Type a token into the form and submit it, exactly like an operator would
// (fill + click; no DOM value assignment, so the console's own onsubmit runs).
export async function submitLogin(page, token) {
  await page.locator("#token").fill(token);
  await page.locator("#login button[type=submit]").click();
}

export async function login(page, base, token = TEST_TOKEN) {
  await page.goto(base + "/console", { waitUntil: "domcontentloaded" });
  await page.waitForSelector("#token", { state: "visible" });
  await submitLogin(page, token);
  await page.waitForFunction(() => {
    const w = document.getElementById("whoami");
    return !!(w && w.textContent.trim().length > 0);
  }, null, { timeout: 15000 });
  return page;
}

// Logged in through the real form — no sessionStorage seeding anywhere.
export async function newPage(browser, base) {
  const page = await newBarePage(browser);
  return login(page, base);
}

// Navigate to a view and wait until it rendered real content (no skeleton left).
export async function gotoView(page, base, hash) {
  await page.goto(base + "/console" + hash, { waitUntil: "domcontentloaded" });
  await page.waitForFunction(() => {
    const v = document.getElementById("view");
    if (!v) return false;
    if (v.querySelector(".skeleton")) return false;
    return v.innerText.trim().length > 5;
  }, null, { timeout: 15000 });
}

export const viewText = (page) => page.locator("#view").innerText();
