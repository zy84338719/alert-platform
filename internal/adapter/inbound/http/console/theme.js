// Theme bootstrap for the console shell.
//
// WHY a separate same-origin file: the platform serves a strict CSP
// (script-src 'self', internal/infrastructure/platform/security.go), which
// blocks inline <script> outright. This used to be an inline block in
// index.html, so it silently never executed on the deployed cluster: the saved
// theme was ignored on every reload, dark-mode operators got the white flash
// this code exists to prevent, and "follow the OS preference" never applied.
// Keeping it external lets the CSP stay strict — no 'unsafe-inline', no
// per-response nonce to thread through the template.
//
// It must stay a blocking script in <head> (no defer/async): the attribute has
// to be set before first paint, which is the whole point.
(function () {
  var t = null;
  try { t = localStorage.getItem("ap_theme"); } catch (e) { /* private mode */ }
  if (!t) {
    t = window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
  }
  document.documentElement.setAttribute("data-theme", t);
})();
