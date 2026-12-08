// alert-platform console (NOTI-004): a dependency-free static SPA served from
// the alert-api binary (go:embed). No build toolchain by design — the Vue3
// toolchain joins when the frontend team onboards (docs/13 R10 replan).
"use strict";

const state = { token: sessionStorage.getItem("ap_token") || "", who: null };

async function api(method, path, body) {
  const res = await fetch(path, {
    method,
    headers: {
      "Content-Type": "application/json",
      ...(state.token ? { Authorization: "Bearer " + state.token } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  if (res.status === 401) { setWho(null); throw new Error("未认证（401）：请登录"); }
  const json = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(json.message || res.status + " " + res.statusText);
  // Responses use the unified envelope {code, data, message} (mw.Fail/Success).
  return json.data !== undefined ? json.data : json;
}

// wire format note (docs/07): Timestamps travel as {seconds, nanos} objects.
function ts(o) { return o && o.seconds ? new Date(o.seconds * 1000).toLocaleString() : "—"; }

function setWho(who) {
  state.who = who;
  const el = document.getElementById("whoami");
  if (who) { el.textContent = `${who.actor_id} · ${who.role}`; sessionStorage.setItem("ap_token", state.token); }
  else { el.textContent = ""; sessionStorage.removeItem("ap_token"); }
}

async function whoami() {
  if (!state.token) return setWho(null);
  try {
    // probes: any authed read both proves the token and yields nothing sensitive
    await api("GET", "/alerts/v1?page_size=1");
    setWho({ actor_id: "已登录", role: "ok" });
  } catch { setWho(null); }
}

function esc(s) { return String(s ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c])); }

// ---------------------------------------------------------------- views
const views = {};

views.home = {
  async render(main) {
    const [alerts, critical, incidents, notifFailed, edges, sources] = await Promise.all([
      api("GET", "/alerts/v1?page_size=1"),
      api("GET", "/alerts/v1?severity=SEVERITY_CRITICAL&page_size=1"),
      api("GET", "/incidents/v1?status=open"),
      api("GET", "/notifications/v1?status=failed"),
      api("GET", "/edge/v1/status"),
      api("GET", "/sources/v1"),
    ]);
    const degraded = (sources.sources || []).filter((x) => x.health_status !== "ok").length;
    const edgeRows = (edges.edges || []).map((e) =>
      "<div>" + esc(e.source_id.slice(0, 8)) + "… 缓冲 " + fmtBytes(e.wal_bytes) +
      " · 待确认 " + e.wal_pending + " 条 · " + esc(e.updated_at) + "</div>").join("");
    main.innerHTML =
      '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px">' +
      card("当前告警", alerts.total_estimate ?? 0, "活跃实例（pending/firing/stale）") +
      card("严重告警", critical.total_estimate ?? 0, "CRITICAL 等级") +
      card("故障 Incident", (incidents.incidents || []).length, "处置状态 open") +
      card("通知失败", (notifFailed.tasks || []).length, "failed（含退避重试中）") +
      card("来源健康", degraded === 0 ? "全部正常" : (degraded + " 异常"), "health_status 非 ok 的来源数") +
      '</div><div class="card mt"><b>Edge 缓冲水位</b>' +
      (edgeRows || '<span class="muted">无 edge 上报（Edge 接入后每分钟心跳）。</span>') +
      "</div>" +
      '<div class="card mt"><b>趋势（近 1 小时）</b><span class="muted"> — 平台自身指标，来自指标中心；本页每 30s 自动刷新</span></div>' +
      '<div id="home-trends" style="display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:12px"></div>' +
      '<div class="card mt"><b>活跃告警分布（按命名空间）</b><div id="dist-body" class="mt"><span class="muted">统计中…</span></div></div>';
    loadHomeTrends();
    loadHomeDist();
    startRefresh(() => { loadHomeTrends(); loadHomeDist(); }, 30);
  },
};

// Home dashboards: three platform trends + one distribution bar list. Both are
// best-effort — a missing Prometheus shows the reason inline instead of
// breaking the page.
async function loadHomeTrends() {
  const box = document.getElementById("home-trends");
  if (!box) return;
  const specs = [
    ["ingest_events_rate", "摄入速率", "events/s"],
    ["consumer_lag", "消费延迟", "events"],
    ["processor_p95", "处理 P95", "s"],
  ];
  const end = Math.floor(Date.now() / 1000);
  const start = end - 3600;
  const cards = await Promise.all(specs.map(async ([m, title, unit]) => {
    try {
      const res = await api("GET", "/metrics/v1/query?metric=" + encodeURIComponent(m) +
        "&start=" + start + "&end=" + end + "&step=60");
      return '<div class="card"><b>' + esc(title) + '</b> <span class="muted">' + esc(unit) + "</span>" + sparkSvg(res) + "</div>";
    } catch (e) {
      return '<div class="card"><b>' + esc(title) + '</b><p class="muted">' + esc(e.message) + "</p></div>";
    }
  }));
  box.innerHTML = cards.join("");
}

function sparkSvg(res) {
  const s = (res.series || [])[0];
  const pts = (s && s.points) || [];
  if (!pts.length) return '<p class="muted">该时间窗暂无数据。</p>';
  const W = 320, H = 90, P = 6;
  const xs = pts.map((p) => p.timestamp), ys = pts.map((p) => p.value);
  const minX = Math.min.apply(null, xs), maxX = Math.max.apply(null, xs);
  const maxY = Math.max.apply(null, ys.concat([1e-9])), minY = Math.min.apply(null, ys.concat([0]));
  const x = (v) => P + ((v - minX) / (maxX - minX || 1)) * (W - 2 * P);
  const y = (v) => H - P - ((v - minY) / (maxY - minY || 1)) * (H - 2 * P);
  const line = pts.map((p) => x(p.timestamp).toFixed(1) + "," + y(p.value).toFixed(1)).join(" ");
  const last = pts[pts.length - 1].value;
  return '<div style="font-size:20px;margin:4px 0">' + esc(last.toFixed(3)) + "</div>" +
    '<svg viewBox="0 0 ' + W + " " + H + '" style="width:100%;height:auto">' +
    '<polyline fill="none" stroke="#2563eb" stroke-width="1.6" points="' + line + '"/></svg>';
}

async function loadHomeDist() {
  const box = document.getElementById("dist-body");
  if (!box) return;
  try {
    const res = await api("GET", "/alerts/v1?page_size=200");
    const counts = {};
    for (const a of (res.alerts || [])) {
      if (a.monitor_state !== "firing") continue;
      const ns = (a.labels || {}).namespace || "(cluster)";
      counts[ns] = (counts[ns] || 0) + 1;
    }
    const rows = Object.entries(counts).sort((a, b) => b[1] - a[1]).slice(0, 8);
    if (!rows.length) { box.innerHTML = '<span class="muted">无 firing 告警。</span>'; return; }
    const max = rows[0][1];
    box.innerHTML = rows.map(([ns, n]) =>
      '<div style="display:flex;align-items:center;gap:10px;margin:3px 0">' +
      '<span class="muted" style="width:170px;text-align:right">' + esc(ns) + "</span>" +
      '<span style="display:inline-block;height:12px;border-radius:3px;background:#2563eb;width:' +
      (Math.max(4, Math.round((n / max) * 240))) + 'px"></span><b>' + n + "</b></div>").join("");
  } catch (e) {
    box.innerHTML = '<span class="error">' + esc(e.message) + "</span>";
  }
}

function card(title, value, hint) {
  return '<div class="card"><b>' + esc(title) + '</b>' +
    '<div style="font-size:28px;margin:6px 0">' + esc(String(value)) + "</div>" +
    '<span class="muted">' + esc(hint) + "</span></div>";
}

function fmtBytes(n) {
  if (n > 1048576) return (n / 1048576).toFixed(1) + " MiB";
  if (n > 1024) return (n / 1024).toFixed(1) + " KiB";
  return n + " B";
}

// SourceType is a protobuf enum, so the registry list carries a NUMBER
// (docs/07: snake_case 字段名与数字枚举不变) — never the enum name the table
// wants to show. Map it, and keep the string branch for a protojson caller.
const SOURCE_TYPE_NAMES = ["unspecified", "deepflow", "alertmanager", "huatuo", "custom"];
function sourceTypeName(v) {
  if (typeof v === "number") return SOURCE_TYPE_NAMES[v] || String(v);
  return String(v ?? "").toLowerCase().replace("source_type_", "");
}

views.system = {
  async render(main) {
    // SYS-001: read-only consolidated view. No management operations here —
    // writes go through the audited APIs above.
    const [edges, sources] = await Promise.all([
      api("GET", "/edge/v1/status"),
      api("GET", "/sources/v1?include_disabled=true"),
    ]);
    const rows = (sources.sources || []).map((x) => {
      return "<tr><td>" + esc(x.name) + "</td><td>" + esc(x.source_id.slice(0, 8)) + "…</td><td>" +
        esc(sourceTypeName(x.source_type)) + "</td><td>" +
        (x.enabled ? "启用" : "停用") + "</td><td>" + esc(x.health_status) + "</td></tr>";
    }).join("");
    main.innerHTML =
      '<p class="muted">只读视图：租户/来源/edge 状态。管理操作（来源增删、令牌签发）走审计 API 与流程，本页无入口。</p>' +
      "<table><tr><th>来源</th><th>ID</th><th>类型</th><th>状态</th><th>健康</th></tr>" +
      (rows || '<tr><td colspan="5" class="muted">无。</td></tr>') + "</table>" +
      '<div class="card mt"><b>Edge</b><div>' +
      ((edges.edges || []).map((e) => esc(e.source_id.slice(0, 8)) + "… " + fmtBytes(e.wal_bytes)).join("<br>") || "无上报") +
      "</div></div>";
  },
};

views.notifications = {
  async render(main) {
    main.innerHTML =
      '<div class="card"><form class="inline" id="nf">' +
      '<label>状态<select name="status"><option value="">全部</option><option>pending</option>' +
      '<option>sent</option><option>retry_scheduled</option><option>failed</option>' +
      '<option>suppressed</option></select></label>' +
      '<label>条数<select name="limit"><option>50</option><option>100</option><option>200</option></select></label>' +
      '<button class="primary">查询</button>' +
      '<span class="muted">只有 failed 的任务可以重发</span></form></div>' +
      '<div id="nlist"><p class="muted">加载中…</p></div>';

    const load = async () => {
      const q = Object.fromEntries(new FormData(document.getElementById("nf")));
      const params = new URLSearchParams(Object.entries(q).filter((kv) => kv[1]));
      const box = document.getElementById("nlist");
      const d = await api("GET", "/notifications/v1?" + params.toString());
      const list = d.tasks || [];
      const rows = list.map((t) => {
        const cls = t.status === "sent" ? "resolved" : (t.status === "failed" ? "firing" : "pending");
        const canReplay = t.status === "failed";
        return "<tr><td>" + esc(t.created_at) + "</td><td>" + esc(t.notification_type) + "</td>" +
          '<td><span class="badge ' + cls + '">' + esc(t.status) + "</span></td>" +
          "<td>" + esc(String(t.attempts)) + "</td>" +
          "<td>" + esc(t.receiver_id || "—") + "</td>" +
          '<td style="max-width:420px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">' +
          esc(t.message || "") + "</td>" +
          '<td class="row-actions">' +
          (canReplay ? '<button data-replay="' + esc(t.task_id || t.id) + '">重发</button>' : "") +
          "</td></tr>";
      }).join("");
      box.innerHTML =
        "<table><tr><th>时间</th><th>类型</th><th>状态</th><th>尝试</th><th>接收人</th><th>消息</th><th></th></tr>" +
        (rows || '<tr><td colspan="7" class="muted">无投递记录。</td></tr>') + "</table>" +
        '<p class="muted">共 ' + list.length + " 条（最多 " + esc(String(q.limit || 50)) + "）</p>";
      box.querySelectorAll("button[data-replay]").forEach((b) => {
        b.onclick = async () => {
          b.disabled = true;
          try {
            await api("POST", "/notifications/v1/" + b.dataset.replay + "/replay");
            toast("已重新入队，稍后可在本页看到状态变化");
            await load();
          } catch (e) {
            b.disabled = false;
            toast("重发失败：" + e.message + "（只有 failed 任务可重发）", true);
          }
        };
      });
    };
    document.getElementById("nf").onsubmit = (e) => {
      e.preventDefault();
      load().catch((err) => { document.getElementById("nlist").innerHTML = '<p class="error">' + esc(err.message) + "</p>"; });
    };
    await load();
  },
};

views.edges = {
  async render(main) {
    const [edges, sources] = await Promise.all([
      api("GET", "/edge/v1/status"),
      api("GET", "/sources/v1"),
    ]);
    const edgeBySrc = {};
    (edges.edges || []).forEach((e) => { edgeBySrc[e.source_id] = e; });
    const rows = (sources.sources || []).map((x) => {
      const e = edgeBySrc[x.source_id];
      const health = x.health_status === "ok"
        ? '<span class="ok">ok</span>'
        : '<span class="badge firing">' + esc(x.health_status) + "</span>";
      const seen = x.last_seen_at ? new Date(x.last_seen_at.seconds * 1000).toLocaleString() : "—";
      return "<tr><td>" + esc(x.name) + "</td><td>" +
        esc(sourceTypeName(x.source_type)) + "</td><td>" + health +
        "</td><td>" + seen + "</td><td>" + (e ? fmtBytes(e.wal_bytes) : "—") +
        "</td><td>" + (e ? e.wal_pending : "—") + "</td></tr>";
    }).join("");
    main.innerHTML = "<table><tr><th>来源</th><th>类型</th><th>健康</th><th>LastSeen</th><th>缓冲水位</th><th>待确认</th></tr>" +
      (rows || '<tr><td colspan="6" class="muted">无来源。</td></tr>') +
      '</table><p class="muted">重连次数与消费 Lag 以 /metrics（alert_platform_edge_*）为准——SRE 视图。</p>';
  },
};

views.alerts = {
  async render(main) {
    let sources = [];
    try {
      const s = await api("GET", "/sources/v1?include_disabled=true");
      sources = s.sources || [];
    } catch (e) { sources = []; }
    const srcOpts = sources.map((s) =>
      '<option value="' + esc(s.source_id) + '">' + esc(s.name) + "</option>").join("");
    main.innerHTML =
      '<div class="card"><form class="inline" id="f">' +
      '<label>状态<select name="state"><option value="">活跃</option><option>pending</option>' +
      '<option>firing</option><option>stale</option><option>resolved</option></select></label>' +
      '<label>等级<select name="severity"><option value="">全部</option>' +
      '<option>SEVERITY_CRITICAL</option><option>SEVERITY_ERROR</option>' +
      '<option>SEVERITY_WARNING</option><option>SEVERITY_INFO</option></select></label>' +
      '<label>来源<select name="source_id"><option value="">全部</option>' + srcOpts + "</select></label>" +
      '<label>名称<input name="name" placeholder="包含匹配" style="width:140px"></label>' +
      '<button class="primary">查询</button>' +
      '<label style="flex-direction:row;align-items:center;gap:4px">' +
      '<input type="checkbox" id="autoref"> 自动刷新 10s</label>' +
      '</form></div><div id="alist"><p class="muted">加载中…</p></div>';

    // Paging keeps a stack of next_page_tokens; index 0 is the first page.
    const tokens = [""];
    let page = 0;

    const load = async () => {
      const form = document.getElementById("f");
      const q = Object.fromEntries(new FormData(form));
      q.page_size = "25";
      q.page_token = tokens[page] || "";
      const params = new URLSearchParams(Object.entries(q).filter((kv) => kv[1]));
      const box = document.getElementById("alist");
      const d = await api("GET", "/alerts/v1?" + params.toString());
      const list = d.alerts || [];
      if (d.next_page_token) { tokens[page + 1] = d.next_page_token; }
      const rows = list.map((a) =>
        "<tr><td>" + esc(a.name) + '<div class="muted">' + esc(String(a.episode_key || "").slice(0, 8)) + "…</div></td>" +
        '<td><span class="badge ' + esc(a.monitor_state) + '">' + esc(a.monitor_state) + "</span></td>" +
        "<td>" + esc(String(a.severity || "").replace("SEVERITY_", "")) + "</td>" +
        "<td>" + esc(a.cluster_id || "") + " / " + esc(a.entity_type || "") + ":" + esc(a.entity_uid || "") + "</td>" +
        "<td>" + ts(a.last_observed_at) + "</td>" +
        '<td><a href="#/alerts/' + esc(a.instance_id) + '">详情</a></td></tr>').join("");
      box.innerHTML =
        "<table><tr><th>告警</th><th>状态</th><th>等级</th><th>集群/对象</th><th>最近观察</th><th></th></tr>" +
        (rows || '<tr><td colspan="6" class="muted">无匹配告警。</td></tr>') + "</table>" +
        '<div class="pager"><button id="prev"' + (page === 0 ? " disabled" : "") + ">上一页</button>" +
        '<button id="next"' + (d.next_page_token ? "" : " disabled") + ">下一页</button>" +
        '<span class="muted">共 ' + esc(String(d.total_estimate || list.length)) + " 条 · 第 " + (page + 1) + " 页</span></div>";
      document.getElementById("prev").onclick = () => { if (page > 0) { page--; load(); } };
      document.getElementById("next").onclick = () => { if (tokens[page + 1]) { page++; load(); } };
    };

    document.getElementById("f").onsubmit = (e) => {
      e.preventDefault();
      tokens.length = 1;
      tokens[0] = "";
      page = 0;
      load().catch((err) => { document.getElementById("alist").innerHTML = '<p class="error">' + esc(err.message) + "</p>"; });
    };
    document.getElementById("autoref").onchange = (e) => {
      if (e.target.checked) { startRefresh(load, 10); toast("已开启自动刷新（10s）"); }
      else { stopRefresh(); toast("已关闭自动刷新"); }
    };
    await load();
  },
};

views.alertDetail = {
  async render(main, id) {
    const [a, tl] = await Promise.all([
      api("GET", "/alerts/v1/" + id),
      api("GET", `/alerts/v1/${id}/transitions`),
    ]);
    main.innerHTML = `
      <div class="card"><b>${esc(a.alert.name)}</b>
        <span class="badge ${a.alert.monitor_state}">${a.alert.monitor_state}</span>
        <table class="mt">
          <tr><th>等级</th><td>${esc(a.alert.severity)}</td><th>版本</th><td>${a.alert.version}</td></tr>
          <tr><th>开始</th><td>${ts(a.alert.starts_at)}</td><th>结束</th><td>${ts(a.alert.ends_at)}</td></tr>
          <tr><th>fingerprint</th><td colspan="3"><code>${esc(a.alert.fingerprint)}</code></td></tr>
          <tr><th>labels</th><td colspan="3"><pre>${esc(JSON.stringify(a.alert.labels || {}, null, 2))}</pre></td></tr>
        </table></div>
      <div class="card"><b>状态时间线（原始事件引用）</b>
        <table><tr><th>时间</th><th>from → to</th><th>事件</th></tr>
        ${(tl.transitions || []).map((t) => `<tr><td>${ts(t.transition_at)}</td>
          <td>${esc(t.from_state || "∅")} → <b>${esc(t.to_state)}</b></td>
          <td><code>${esc(t.event_id)}</code></td></tr>`).join("") || '<tr><td colspan="3" class="muted">无迁移</td></tr>'}
        </table></div>
      <div class="card"><b>历史 episodes</b> <span class="muted">— 同一 fingerprint 的每次出现（判断是否反复）</span>
        <div id="eps" class="mt"><span class="muted">加载中…</span></div></div>`;
    loadEpisodes(a.alert.fingerprint, a.alert.instance_id);
  },
};

// Every episode of one logical alert (same fingerprint, any state). A flapping
// resource shows many short episodes here even though the console otherwise
// only lists the current ones.
async function loadEpisodes(fingerprint, currentID) {
  const box = document.getElementById("eps");
  if (!box || !fingerprint) { if (box) box.innerHTML = '<span class="muted">无 fingerprint</span>'; return; }
  try {
    const d = await api("GET", "/alerts/v1?state=all&page_size=50&fingerprint=" + encodeURIComponent(fingerprint));
    const list = d.alerts || [];
    if (!list.length) { box.innerHTML = '<span class="muted">无历史记录。</span>'; return; }
    box.innerHTML = '<table><tr><th>开始</th><th>结束</th><th>状态</th><th>最近观察</th><th></th></tr>' +
      list.map((x) =>
        "<tr><td>" + ts(x.starts_at) + "</td><td>" + ts(x.ends_at) + "</td>" +
        '<td><span class="badge ' + esc(x.monitor_state) + '">' + esc(x.monitor_state) + "</span></td>" +
        "<td>" + ts(x.last_observed_at) + "</td>" +
        "<td>" + (x.instance_id === currentID ? '<span class="muted">当前</span>'
          : '<a href="#/alerts/' + esc(x.instance_id) + '">查看</a>') + "</td></tr>").join("") +
      "</table>";
  } catch (e) {
    box.innerHTML = '<span class="error">' + esc(e.message) + "</span>";
  }
}

// IncidentStatus arrives as a protobuf NUMBER over the wire (docs/07:
// 数字枚举); map it defensively regardless of the wire form.
function incidentStatusName(v) {
  if (typeof v === "number") {
    return ["", "open", "acknowledged", "mitigated", "closed"][v] || String(v);
  }
  return String(v).toLowerCase().replace("incident_status_", "");
}

views.incidents = {
  async render(main) {
    const tabs = ["", "open", "acknowledged", "mitigated", "closed"];
    const labels = { "": "全部", open: "打开", acknowledged: "已确认", mitigated: "已缓解", closed: "已关闭" };
    let status = "";
    const tokens = [""];
    let page = 0;

    main.innerHTML =
      '<div class="tabs" id="itabs">' + tabs.map((t) =>
        '<button data-st="' + t + '"' + (t === "" ? ' class="on"' : "") + ">" + labels[t] + "</button>").join("") +
      '</div><div id="ilist"><p class="muted">加载中…</p></div>';

    const load = async () => {
      const q = { page_size: "25", page_token: tokens[page] || "" };
      if (status) { q.status = status; }
      const d = await api("GET", "/incidents/v1?" + new URLSearchParams(q).toString());
      const list = d.incidents || [];
      if (d.next_page_token) { tokens[page + 1] = d.next_page_token; }
      const rows = list.map((i) => {
        const st = incidentStatusName(i.status);
        const canAck = st === "open" || st === "acknowledged" ? st === "open" : false;
        return "<tr><td><a href=\"#/incidents/" + esc(i.incident_id) + "\"><code>" +
          esc(String(i.incident_id).slice(0, 8)) + "…</code></a></td>" +
          "<td>" + esc(String(i.correlation_key || "").slice(0, 28)) + "…</td>" +
          '<td><span class="badge ' + st + '">' + st + "</span></td>" +
          "<td>v" + esc(String(i.version)) + "</td>" +
          '<td class="row-actions">' +
          (canAck ? '<button data-ack="' + esc(i.incident_id) + '" data-ver="' + esc(String(i.version)) + '">ACK</button> ' : "") +
          '<a href="#/incidents/' + esc(i.incident_id) + '">详情</a></td></tr>';
      }).join("");
      document.getElementById("ilist").innerHTML =
        "<table><tr><th>Incident</th><th>标题</th><th>处置状态</th><th>版本</th><th>操作</th></tr>" +
        (rows || '<tr><td colspan="5" class="muted">无 Incident。</td></tr>') + "</table>" +
        '<div class="pager"><button id="iprev"' + (page === 0 ? " disabled" : "") + ">上一页</button>" +
        '<button id="inext"' + (d.next_page_token ? "" : " disabled") + ">下一页</button>" +
        '<span class="muted">第 ' + (page + 1) + " 页</span></div>" +
        '<p class="muted">ACK 只改处置状态，监控状态不变（FR-008）；全量告警 resolved 满 10 分钟后会被自动关闭。</p>';
      document.getElementById("iprev").onclick = () => { if (page > 0) { page--; load(); } };
      document.getElementById("inext").onclick = () => { if (tokens[page + 1]) { page++; load(); } };
      document.querySelectorAll("button[data-ack]").forEach((b) => {
        b.onclick = async () => {
          b.disabled = true;
          try {
            await api("POST", "/incidents/v1/" + b.dataset.ack + "/acknowledge", {
              incident_id: b.dataset.ack,
              idempotency_key: "ack-" + b.dataset.ack + "-" + Date.now(),
              expected_version: Number(b.dataset.ver),
            });
            toast("已确认（ACK）");
            await load();
          } catch (e) {
            b.disabled = false;
            toast("ACK 失败：" + e.message, true);
          }
        };
      });
    };

    document.querySelectorAll("#itabs button").forEach((b) => {
      b.onclick = () => {
        status = b.dataset.st;
        document.querySelectorAll("#itabs button").forEach((x) => x.classList.toggle("on", x === b));
        tokens.length = 1; tokens[0] = ""; page = 0;
        load().catch((e) => { document.getElementById("ilist").innerHTML = '<p class="error">' + esc(e.message) + "</p>"; });
      };
    });
    await load();
  },
};

window.ack = async function (incidentId, version) {
  const key = "ack-" + incidentId + "-" + Date.now();
  try {
    await api("POST", `/incidents/v1/${incidentId}/acknowledge`, {
      incident_id: incidentId, idempotency_key: key, expected_version: version,
    });
    route();
  } catch (e) { alert("ACK 失败：" + e.message + "（版本冲突会返回 409）"); }
};

views.incidentDetail = {
  async render(main, id) {
    const d = await api("GET", "/incidents/v1/" + id + "/detail");
    const links = (d.linked_alerts || []).map((la) => {
      const started = la.started_at ? new Date(la.started_at.seconds * 1000).toLocaleString() : "—";
      return "<tr><td>" + esc(la.name) + "</td><td><code>" + esc(la.relation_type) + "</code></td><td>" +
        esc((la.severity || "").replace("SEVERITY_", "")) + ' </td><td><span class="badge ' + la.monitor_state + '">' +
        esc(la.monitor_state) + "</span></td><td>" + started +
        ' </td><td><button class="unlink-btn" data-incident="' + esc(d.incident.incident_id) + '" data-instance="' + esc(la.instance_id) + '">解除</button></td></tr>';
    }).join("");
    const escRows = (d.escalations || []).map((e) => "<tr><td>stage " + e.stage + "</td><td>v" + e.policy_version +
      "</td><td>" + new Date(e.notified_at.seconds * 1000).toLocaleString() + "</td></tr>").join("");
    main.innerHTML =
      '<div class="card"><b>' + esc(d.incident.correlation_key.slice(0, 24)) + '…</b> ' +
      '<span class="badge ' + incidentStatusName(d.incident.status) + '">' +
      incidentStatusName(d.incident.status) + "</span> v" + d.incident.version +
      '<p class="muted">关联 ≠ 已证实根因（US-01）：auto_correlated/manual 是证据关联，不是根因结论。</p></div>' +
      '<div class="card"><b>关联告警</b><table><tr><th>告警</th><th>关联类型</th><th>等级</th><th>状态</th><th>开始</th><th></th></tr>' +
      (links || '<tr><td colspan="6" class="muted">无关联。</td></tr>') + "</table></div>" +
      '<div class="card"><b>升级记录</b><table><tr><th>阶段</th><th>策略版本</th><th>时间</th></tr>' +
      (escRows || '<tr><td colspan="3" class="muted">未升级（5 分钟未 ACK 触发）。</td></tr>') + "</table></div>";
    main.querySelectorAll(".unlink-btn").forEach((btn) => {
      btn.onclick = async () => {
        try {
          await api("POST", "/incidents/v1/" + btn.dataset.incident + "/unlink/" + btn.dataset.instance, {});
          location.hash = "#/incidents/" + btn.dataset.incident;
          route();
        } catch (e) { alert("解除失败：" + e.message); }
      };
    });
  },
};

window.unlink = async function (incidentId, instanceId) {
  try {
    await api("POST", "/incidents/v1/" + incidentId + "/unlink/" + instanceId, {});
    location.hash = "#/incidents/" + incidentId;
    route();
  } catch (e) { alert("解除失败：" + e.message); }
};

views.silences = {
  async render(main) {
    const d = await api("GET", "/policies/v1/silences?include_expired=true");
    main.innerHTML = `
      <div class="card"><b>新建静默</b>
        <form class="inline" id="ns">
          <label>matcher（name op value 空格分隔，多行 AND）
            <textarea name="matchers" rows="3" placeholder="ns EQ demo
severity EQ critical"></textarea></label>
          <label>时长(分钟)<input name="minutes" type="number" value="60" min="1"></label>
          <label>原因<input name="reason" size="24" placeholder="变更窗口"></label>
          <button class="primary">创建</button>
        </form></div>
      <table><tr><th>ID</th><th>matchers</th><th>窗口</th><th>状态</th><th></th></tr>
      ${(d.silences || []).map((s) => `<tr>
        <td><code>${esc(s.silence_id.slice(0, 8))}…</code></td>
        <td>${s.matchers.map((m) => `<code>${esc(m.name)} ${esc(m.operation)} ${esc(m.value)}</code>`).join("<br>")}</td>
        <td>${ts(s.starts_at)} → ${ts(s.ends_at)}</td>
        <td>${new Date(s.ends_at.seconds * 1000) > new Date() ? '<span class="ok">生效中</span>' : '<span class="muted">已过期</span>'}</td>
        <td>${new Date(s.ends_at.seconds * 1000) > new Date() ? `<button onclick="revokeSil('${esc(s.silence_id)}')">撤销</button>` : ""}</td>
      </tr>`).join("") || '<tr><td colspan="5" class="muted">无静默。</td></tr>'}
      </table>
      <div class="card mt"><b>命中模拟器</b>
        <form class="inline" id="pv">
          <label>labels（name=value，每行一个）<textarea name="labels" rows="3" placeholder="ns=demo"></textarea></label>
          <button>模拟</button>
        </form><div id="pvr"></div></div>`;
    document.getElementById("ns").onsubmit = async (e) => {
      e.preventDefault();
      const f = new FormData(e.target);
      const matchers = f.get("matchers").split("\n").map((l) => l.trim()).filter(Boolean)
        .map((l) => { const [name, operation, ...rest] = l.split(/\s+/); return { name, operation, value: rest.join(" ") }; });
      const now = Math.floor(Date.now() / 1000);
      if (!matchers.length) { toast("至少要有一个 matcher", true); return; }
      try {
        await api("POST", "/policies/v1/silences", {
          matchers,
          starts_at: { seconds: now },
          ends_at: { seconds: now + Number(f.get("minutes")) * 60 },
          reason: f.get("reason") || "console",
        });
        toast("静默已创建（" + f.get("minutes") + " 分钟）");
        route();
      } catch (err) {
        toast("创建失败：" + err.message, true);
      }
    };
    document.getElementById("pv").onsubmit = async (e) => {
      e.preventDefault();
      const labels = Object.fromEntries(new FormData(e.target).get("labels")
        .split("\n").map((l) => l.trim()).filter(Boolean).map((l) => l.split("=")));
      const d = await api("POST", "/policies/v1/silences/preview", { labels });
      document.getElementById("pvr").innerHTML = (d.matches || []).map((m) => `
        <div class="card"><code>${esc(m.silence_id.slice(0, 8))}…</code>
          ${m.silenced ? '<b class="badge firing">会静默</b>' : '<span class="badge resolved">不静默</span>'}
          <div class="mt">命中：${m.matched.map(esc).join("，") || "—"}<br>未命中：${m.unmatched.map(esc).join("，") || "—"}</div>
        </div>`).join("") || '<p class="muted">无静默可评估。</p>';
    };
  },
};

window.revokeSil = async function (id) {
  try {
    await api("POST", "/policies/v1/silences/" + id + "/revoke");
    toast("静默已撤销");
    route();
  } catch (e) {
    toast("撤销失败：" + e.message, true);
  }
};

views.routes = {
  async render(main) {
    const [r, ch] = await Promise.all([api("GET", "/policies/v1/routes"), api("GET", "/channels/v1")]);
    const channelOpts = (ch.channels || []).map((c) => `<option value="${esc(c.channel_id)}">${esc(c.name)} (${esc(c.type)})</option>`).join("");
    main.innerHTML = `
      <div class="card"><b>新建路由（版本化，创建即生效）</b>
        <form class="inline" id="nr">
          <label>matcher（name op value 每行一条）
            <textarea name="matchers" rows="3" placeholder="ns EQ prod"></textarea></label>
          <label>优先级<input name="priority" type="number" value="10"></label>
          <label>渠道<select name="channel">${channelOpts}</select></label>
          <label>恢复也通知<input type="checkbox" name="send_resolved" checked></label>
          <button class="primary">创建</button>
        </form></div>
      <table><tr><th>策略</th><th>优先级</th><th>matchers</th><th>版本</th><th></th></tr>
      ${(r.routes || []).map((p) => `<tr>
        <td><code>${esc(p.policy_id.slice(0, 8))}…</code></td><td>${p.priority}</td>
        <td>${p.matchers.map((m) => `<code>${esc(m.name)} ${esc(m.operation)} ${esc(m.value)}</code>`).join("<br>")}</td>
        <td>v${p.version}</td>
        <td><button onclick="toggleRoute('${esc(p.policy_id)}', ${p.version})">停用</button></td>
      </tr>`).join("") || '<tr><td colspan="5" class="muted">无路由（将回退默认渠道）。</td></tr>'}
      </table>`;
    document.getElementById("nr").onsubmit = async (e) => {
      e.preventDefault();
      const f = new FormData(e.target);
      const matchers = f.get("matchers").split("\n").map((l) => l.trim()).filter(Boolean)
        .map((l) => { const [name, operation, ...rest] = l.split(/\s+/); return { name, operation, value: rest.join(" ") }; });
      await api("POST", "/policies/v1/routes", {
        priority: Number(f.get("priority")),
        matchers,
        receiver_ids: [f.get("channel")],
        send_resolved: f.get("send_resolved") === "on",
      });
      route();
    };
  },
};

window.toggleRoute = async function (id, version) {
  try {
    await api("POST", `/policies/v1/routes/${id}/set-enabled`, { policy_id: id, enabled: false, expected_version: version });
  } catch (e) { alert("停用失败：" + e.message + "（expected_version 冲突 → 409）"); }
  route();
};

views.channels = {
  async render(main) {
    const d = await api("GET", "/channels/v1");
    main.innerHTML = `
      <div class="card"><b>新建渠道</b>
        <form class="inline" id="nc">
          <label>名称<input name="name" required></label>
          <label>类型<select name="type"><option>webhook</option><option>feishu</option><option>dingtalk</option></select></label>
          <label>Webhook URL<input name="webhook_url" size="40" placeholder="https://open.feishu.cn/..." required></label>
          <label>密钥(钉钉签名)<input name="secret" type="password"></label>
          <label>设为默认<input type="checkbox" name="is_default"></label>
          <button class="primary">创建</button>
        </form>
        <p class="muted">私网/环回/metadata 地址会被拒绝（T-013 SSRF 双重校验）。</p></div>
      <table><tr><th>名称</th><th>类型</th><th>端点</th><th>默认</th><th>状态</th><th></th></tr>
      ${(d.channels || []).map((c) => `<tr>
        <td>${esc(c.name)}</td><td>${esc(c.type)}</td>
        <td><code>${esc(c.webhook_url.replace(/^([a-z]+:\/\/[^/]+).*/, "$1/…"))}</code></td>
        <td>${c.is_default ? "✓" : ""}</td>
        <td>${c.enabled ? '<span class="ok">启用</span>' : '<span class="muted">停用</span>'}</td>
        <td><button onclick="toggleChannel('${esc(c.channel_id)}', ${!c.enabled})">${c.enabled ? "停用" : "启用"}</button></td>
      </tr>`).join("") || '<tr><td colspan="6" class="muted">无渠道。</td></tr>'}
      </table>`;
    document.getElementById("nc").onsubmit = async (e) => {
      e.preventDefault();
      const f = new FormData(e.target);
      try {
        await api("POST", "/channels/v1", Object.fromEntries(f));
        route();
      } catch (err) { alert("创建失败：" + err.message); }
    };
  },
};

window.toggleChannel = async function (id, enabled) {
  await api("POST", `/channels/v1/${id}/set-enabled`, { channel_id: id, enabled });
  route();
};

views.audit = {
  async render(main) {
    let entries = [];
    const render = () => {
      const actor = (document.getElementById("aactor").value || "").trim().toLowerCase();
      const kw = (document.getElementById("akw").value || "").trim().toLowerCase();
      // Keep the ARRAY: using the joined string's length reported characters
      // (e.g. "显示 6492 / 17 条") instead of matches.
      const matched = entries.filter((e) => {
        const okActor = !actor || String(e.actor_id || "").toLowerCase().includes(actor);
        const blob = (String(e.operation || "") + " " + String(e.object_type || "") + " " +
          JSON.stringify(e.details || {})).toLowerCase();
        return okActor && (!kw || blob.includes(kw));
      });
      const rows = matched.map((e) =>
        "<tr><td>" + esc(e.created_at) + "</td><td>" + esc(e.actor_id) + "</td>" +
        "<td><code>" + esc(e.operation) + "</code></td>" +
        "<td>" + esc(e.object_type) + ":<code>" + esc(String(e.object_id || "").slice(0, 8)) + "…</code></td>" +
        '<td><code style="white-space:pre-wrap">' + esc(JSON.stringify(e.details || {})) + "</code></td></tr>").join("");
      document.getElementById("alist").innerHTML =
        "<table><tr><th>时间</th><th>操作者</th><th>操作</th><th>对象</th><th>详情</th></tr>" +
        (rows || '<tr><td colspan="5" class="muted">无匹配审计记录。</td></tr>') + "</table>" +
        '<p class="muted">显示 ' + matched.length + " / " + entries.length + " 条（在最近拉取的记录内过滤）</p>";
    };
    main.innerHTML =
      '<div class="card"><form class="inline" id="af">' +
      '<label>条数<select id="alimit"><option>100</option><option>200</option><option>500</option></select></label>' +
      '<label>操作者<input id="aactor" placeholder="actor 包含匹配" style="width:140px"></label>' +
      '<label>关键字<input id="akw" placeholder="操作/对象/详情" style="width:160px"></label>' +
      '<button class="primary" type="submit">加载</button></form></div>' +
      '<div id="alist"><p class="muted">加载中…</p></div>';
    const load = async () => {
      const limit = document.getElementById("alimit").value || "100";
      const d = await api("GET", "/audit/v1?limit=" + encodeURIComponent(limit));
      entries = d.entries || [];
      render();
    };
    document.getElementById("af").onsubmit = (e) => { e.preventDefault(); load().catch((err) => toast("加载失败：" + err.message, true)); };
    document.getElementById("aactor").oninput = render;
    document.getElementById("akw").oninput = render;
    await load();
  },
};

views.metrics = {
  async render(main) {
    let catalog;
    try {
      catalog = await api("GET", "/metrics/v1/catalog");
    } catch (e) {
      main.innerHTML = '<p class="error">指标中心不可用：' + esc(e.message) +
        '</p><p class="muted">需要服务端配置 ALERT_PROMETHEUS_URL（Prometheus HTTP API）。</p>';
      return;
    }
    const metrics = catalog.metrics || [];
    if (!metrics.length) { main.innerHTML = '<p class="muted">指标目录为空。</p>'; return; }
    main.innerHTML = `
      <div class="card">
        <form class="inline" id="mq">
          <label>指标<select id="mmetric">${metrics.map((m) =>
            `<option value="${esc(m.name)}">${esc(m.name)} — ${esc(m.description)}</option>`).join("")}</select></label>
          <label>时间窗<select id="mrange">
            <option value="900">15 分钟</option>
            <option value="3600" selected>1 小时</option>
            <option value="21600">6 小时</option>
            <option value="86400">24 小时</option>
          </select></label>
          <label>步长(秒)<input id="mstep" type="number" value="60" min="15" max="3600" style="width:80px"></label>
          <button class="primary">查询</button>
          <label style="flex-direction:row;align-items:center;gap:4px"><input type="checkbox" id="autoref"> 自动刷新 15s</label>
        </form>
        <p class="muted">白名单指标由服务端选定 PromQL；客户端无法注入任意查询。</p>
      </div>
      <div id="mchart"><p class="muted">选择指标后点击查询。</p></div>`;
    const run = async () => {
      const metric = document.getElementById("mmetric").value;
      const range = parseInt(document.getElementById("mrange").value, 10);
      const step = parseInt(document.getElementById("mstep").value, 10) || 60;
      const end = Math.floor(Date.now() / 1000);
      const start = end - range;
      const box = document.getElementById("mchart");
      box.innerHTML = '<p class="muted">查询中…</p>';
      try {
        const res = await api("GET", `/metrics/v1/query?metric=${encodeURIComponent(metric)}&start=${start}&end=${end}&step=${step}`);
        drawMetricChart(box, res);
      } catch (e) {
        box.innerHTML = '<p class="error">查询失败：' + esc(e.message) + '</p>';
      }
    };
    document.getElementById("mq").onsubmit = (e) => { e.preventDefault(); run(); };
    document.getElementById("autoref").onchange = (e) => {
      if (e.target.checked) { startRefresh(run, 15); toast("已开启自动刷新（15s）"); }
      else { stopRefresh(); toast("已关闭自动刷新"); }
    };
    run();
  },
};

function drawMetricChart(box, res) {
  const series = (res.series || []).slice(0, 5);
  if (!series.length || series.every((s) => !(s.points || []).length)) {
    box.innerHTML = '<p class="muted">该时间窗暂无数据。</p>';
    return;
  }
  const W = 860, H = 260, P = 40;
  // IDL shape (P10-007): points are {timestamp, value} objects.
  const pts = series.flatMap((s) => s.points || []);
  const minX = Math.min(...pts.map((p) => p.timestamp));
  const maxX = Math.max(...pts.map((p) => p.timestamp));
  const values = pts.map((p) => p.value);
  let maxY = Math.max(...values);
  let minY = Math.min(0, ...values);
  if (maxY === minY) maxY = minY + 1;
  const x = (v) => P + ((v - minX) / (maxX - minX || 1)) * (W - 2 * P);
  const y = (v) => H - P - ((v - minY) / (maxY - minY)) * (H - 2 * P);
  const colors = ["#4f8cff", "#ff6b6b", "#2ecc71", "#f1c40f", "#9b59b6"];
  const paths = series.map((s, i) => {
    const line = (s.points || []).map((p) => `${x(p.timestamp).toFixed(1)},${y(p.value).toFixed(1)}`).join(" ");
    return `<polyline fill="none" stroke="${colors[i % colors.length]}" stroke-width="1.6" points="${line}"/>`;
  }).join("");
  const legend = series.map((s, i) => {
    const labels = Object.keys(s.labels || {}).length
      ? Object.entries(s.labels).map(([k, v]) => k + "=" + v).join(", ")
      : "(all)";
    const last = (s.points || []).slice(-1)[0];
    return `<div><span style="display:inline-block;width:10px;height:10px;background:${colors[i % colors.length]};margin-right:6px"></span>` +
      esc(labels) + ' · 最新 <b>' + (last ? esc(String(last.value.toFixed(3))) : "—") + "</b></div>";
  }).join("");
  const yTop = esc(String(maxY.toFixed(3)));
  const yBottom = esc(String(minY.toFixed(3)));
  const tFrom = new Date(minX * 1000).toLocaleTimeString();
  const tTo = new Date(maxX * 1000).toLocaleTimeString();
  const vals = (series[0].points || []).map((p) => p.value).filter((v) => Number.isFinite(v));
  const stat = vals.length
    ? '<div class="muted">当前 <b>' + vals[vals.length - 1].toFixed(3) + "</b> · 峰值 <b>" +
      Math.max.apply(null, vals).toFixed(3) + "</b> · 均值 <b>" +
      (vals.reduce((a, b) => a + b, 0) / vals.length).toFixed(3) + "</b> · 样本 " + vals.length + " 点</div>"
    : "";
  box.innerHTML = `<div class="card"><b>${esc(res.metric)}</b> <span class="muted">${esc(res.unit || "")}</span>
    <svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto">
      <line x1="${P}" y1="${H - P}" x2="${W - P}" y2="${H - P}" stroke="#444" stroke-width="1"/>
      <line x1="${P}" y1="${P}" x2="${P}" y2="${H - P}" stroke="#444" stroke-width="1"/>
      <text x="${P - 4}" y="${P + 10}" fill="#888" font-size="11" text-anchor="end">${yTop}</text>
      <text x="${P - 4}" y="${H - P}" fill="#888" font-size="11" text-anchor="end">${yBottom}</text>
      ${paths}
    </svg>
    <div class="muted">${esc(tFrom)} → ${esc(tTo)} · step ${esc(String(res.step_seconds))}s</div>
    ${stat}
    <div class="mt">${legend}</div></div>`;
}


// ------------------------------------------------- P12-011 governance views

function toRFC3339(dtLocal) { return dtLocal ? new Date(dtLocal).toISOString() : ""; }
function nowLocal(offsetMs) {
  const d = new Date(Date.now() + (offsetMs || 0));
  const pad = (n) => String(n).padStart(2, "0");
  return d.getFullYear() + "-" + pad(d.getMonth() + 1) + "-" + pad(d.getDate()) +
    "T" + pad(d.getHours()) + ":" + pad(d.getMinutes());
}
function fmtPct(x) { return (Number(x || 0) * 100).toFixed(1) + "%"; }

views.governance = {
  async render(main) {
    main.innerHTML = `
      <div class="card"><b>策略版本历史（P12-004）</b>
        <form class="inline" id="gv">
          <label>对象类型<select name="object_type"><option>route</option><option>silence</option><option>channel</option></select></label>
          <label>对象 ID<input name="object_id" size="40" placeholder="policy_id / silence_id / channel_id"></label>
          <label>条数<input name="limit" type="number" value="20" style="width:80px"></label>
          <button class="primary">查询</button>
        </form>
        <p class="muted">route/silence 需要 policies:read，channel 需要 channels:read；结果按版本倒序。</p></div>
      <div id="gvout"></div>`;
    document.getElementById("gv").onsubmit = async (e) => {
      e.preventDefault();
      const f = new FormData(e.target);
      const out = document.getElementById("gvout");
      try {
        const d = await api("GET", "/policies/v1/revisions?object_type=" + encodeURIComponent(f.get("object_type")) +
          "&object_id=" + encodeURIComponent(f.get("object_id")) + "&limit=" + encodeURIComponent(f.get("limit")));
        const rows = d.revisions || [];
        out.innerHTML = `<table><tr><th>版本</th><th>动作</th><th>操作人</th><th>时间</th><th>diff</th></tr>
          ${rows.map((r) => `<tr>
            <td>v${r.version}</td><td><code>${esc(r.action)}</code></td>
            <td>${esc(r.actor)}</td><td>${esc(ts(r.created_at))}</td>
            <td><code>${esc(JSON.stringify(r.diff || {}))}</code></td></tr>`).join("")
          || '<tr><td colspan="5" class="muted">无版本记录。</td></tr>'}</table>`;
      } catch (err) { out.innerHTML = '<p class="error">查询失败：' + esc(err.message) + "</p>"; }
    };
  },
};

views.simulate = {
  async render(main) {
    main.innerHTML = `
      <div class="card"><b>策略模拟执行 dry-run（P12-005，零副作用）</b>
        <form class="inline" id="sim">
          <label>起始<input name="from" type="datetime-local" value="${nowLocal(-3600 * 1000)}"></label>
          <label>结束<input name="to" type="datetime-local" value="${nowLocal(0)}"></label>
          <label>条数<input name="limit" type="number" value="200" style="width:90px"></label>
          <button class="primary">回放</button>
        </form>
        <p class="muted">用当前路由/静默回放历史事件窗口；结果与真实入队同源（同输入同决策）。</p></div>
      <div id="simout"></div>`;
    document.getElementById("sim").onsubmit = async (e) => {
      e.preventDefault();
      const f = new FormData(e.target);
      const out = document.getElementById("simout");
      out.innerHTML = '<p class="muted">回放中…</p>';
      try {
        const d = await api("POST", "/policies/v1/simulate", {
          from: toRFC3339(f.get("from")), to: toRFC3339(f.get("to")), limit: Number(f.get("limit")),
        });
        const dec = d.decisions || [];
        out.innerHTML =
          '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px">' +
          card("回放事件", d.evaluated || 0, "跳过 " + (d.skipped || 0) + "（occurrence 等）") +
          card("路由/静默", (d.route_count || 0) + " / " + (d.silence_count || 0), "参与评估的策略数") +
          card("升级预览", (d.escalation_preview || []).length, "窗口末会升级的 incident") + "</div>" +
          '<table class="mt"><tr><th>事件</th><th>时间</th><th>告警</th><th>类型</th><th>策略版本</th><th>静默</th><th>接收人</th></tr>' +
          (dec.map((x) => `<tr>
            <td><code>${esc(String(x.event_id).slice(0, 12))}</code></td><td>${esc(ts(x.occurred_at))}</td>
            <td>${esc(x.alert_name)}</td><td>${esc(x.notification_type)}</td>
            <td>${x.matched_route ? "v" + x.policy_version : "默认渠道"}</td>
            <td>${x.silenced_by ? '<span class="muted">' + esc(String(x.silenced_by).slice(0, 8)) + "…</span>" : ""}</td>
            <td>${(x.receivers || []).map((r) => `<code>${esc(r.receiver_id)}</code>`).join(" ") || '<span class="muted">不投递</span>'}</td></tr>`).join("")
          || '<tr><td colspan="7" class="muted">窗口内无事件。</td></tr>') + "</table>";
      } catch (err) { out.innerHTML = '<p class="error">回放失败：' + esc(err.message) + "</p>"; }
    };
  },
};

views.rollouts = {
  async render(main) {
    const d = await api("GET", "/policies/v1/rollouts");
    const rows = d.rollouts || [];
    main.innerHTML = `
      <div class="card"><b>灰度发布（P12-007）：shadow → partial → full；回滚 = 改回 shadow</b>
        <form class="inline" id="ro">
          <label>路由 ID<input name="policy_id" size="38" placeholder="策略 ID（路由列表可见）"></label>
          <label>阶段<select name="stage"><option>shadow</option><option>partial</option><option>full</option></select></label>
          <label>集群(逗号)<input name="clusters" placeholder="c1,prod" size="18"></label>
          <label>来源(逗号)<input name="sources" placeholder="uuid1,uuid2" size="18"></label>
          <label>比例%<input name="percent" type="number" value="100" min="0" max="100" style="width:80px"></label>
          <button class="primary">保存灰度门</button>
        </form>
        <p class="muted">shadow 不投递但记录 would-be 审计；partial 按告警指纹稳定分桶；DELETE=转正（移除门）。</p></div>
      <table><tr><th>路由</th><th>阶段</th><th>选择器</th><th>比例</th><th>版本</th><th>操作人</th><th>更新时间</th><th></th></tr>
      ${rows.map((r) => `<tr>
        <td><code>${esc(String(r.policy_id).slice(0, 8))}…</code></td>
        <td><b>${esc(r.stage)}</b></td>
        <td>${(r.clusters || []).map((c) => "集群:" + esc(c)).join(" ") || ""} ${(r.sources || []).map((s) => "来源:" + esc(String(s).slice(0, 6))).join(" ") || ""} ${(r.clusters || []).length + (r.sources || []).length ? "" : '<span class="muted">全部</span>'}</td>
        <td>${r.percent ?? 0}%</td><td>v${r.version}</td><td>${esc(r.actor)}</td><td>${esc(ts(r.updated_at))}</td>
        <td>
          <button onclick="rlPreview('${esc(r.policy_id)}')">预览</button>
          <button onclick="rlSet('${esc(r.policy_id)}','shadow')">回滚</button>
          <button onclick="rlClear('${esc(r.policy_id)}')">转正</button>
        </td></tr>`).join("") || '<tr><td colspan="8" class="muted">暂无灰度门（路由按 enabled 全量生效）。</td></tr>'}
      </table><div id="rlout" class="mt"></div>`;
    document.getElementById("ro").onsubmit = async (e) => {
      e.preventDefault();
      const f = new FormData(e.target);
      const clusters = String(f.get("clusters") || "").split(",").map((x) => x.trim()).filter(Boolean);
      const sources = String(f.get("sources") || "").split(",").map((x) => x.trim()).filter(Boolean);
      try {
        await api("POST", "/policies/v1/rollouts", {
          policy_id: f.get("policy_id"), stage: f.get("stage"),
          clusters, sources, percent: Number(f.get("percent")),
        });
        route();
      } catch (err) { alert("保存失败：" + err.message); }
    };
  },
};

window.rlPreview = async function (id) {
  const out = document.getElementById("rlout");
  try {
    const p = await api("GET", "/policies/v1/rollouts/" + id + "/preview?from=" +
      encodeURIComponent(new Date(Date.now() - 3600 * 1000).toISOString()) + "&to=" + encodeURIComponent(new Date().toISOString()));
    out.innerHTML = '<div class="card"><b>受影响面预览</b><div class="mt">' +
      "阶段 " + esc(p.stage) + " · 匹配告警 " + (p.matched ?? 0) + " 条 · 当前准入 " + (p.selected ?? 0) + " 条" +
      (p.sample_ids && p.sample_ids.length ? '<div class="muted mt">样例：' + p.sample_ids.map((x) => esc(String(x).slice(0, 8))).join(", ") + "…</div>" : "") +
      "</div></div>";
  } catch (e) { out.innerHTML = '<p class="error">预览失败：' + esc(e.message) + "</p>"; }
};
window.rlSet = async function (id, stage) {
  try { await api("POST", "/policies/v1/rollouts", { policy_id: id, stage: stage, percent: 0 }); } catch (e) { alert("回滚失败：" + e.message); }
  route();
};
window.rlClear = async function (id) {
  if (!confirm("转正将移除灰度门，路由对全部流量生效。继续？")) return;
  try { await api("DELETE", "/policies/v1/rollouts/" + id); } catch (e) { alert("转正失败：" + e.message); }
  route();
};

views.quality = {
  async render(main) {
    const day = (offsetDays) => {
      const d = new Date(Date.now() + offsetDays * 86400000);
      const pad = (n) => String(n).padStart(2, "0");
      return d.getFullYear() + "-" + pad(d.getMonth() + 1) + "-" + pad(d.getDate());
    };
    const [noise, daily] = await Promise.all([
      api("GET", "/policies/v1/quality/noise"),
      api("GET", "/policies/v1/quality/daily?from=" + day(-7) + "&to=" + day(0)),
    ]);
    const days = daily.days || [];
    main.innerHTML =
      '<div class="card"><b>关联降噪对比（P12-009，最近 24h vs 1:1 基线）</b>' +
      '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;margin-top:8px">' +
      card("触发告警", noise.alerts_firing || 0, "firing 实例（窗口内）") +
      card("Incident", noise.incidents || 0, "基线 " + (noise.baseline_incidents || 0) + " · 降噪 " + fmtPct(noise.incident_reduction_rate)) +
      card("通知", noise.notifications_total || 0, "其中静默 " + (noise.notifications_suppressed || 0) + " · 降噪 " + fmtPct(noise.notification_reduction_rate)) +
      '</div></div>' +
      '<div class="card mt"><b>质量指标日滚存（P12-008，最近 7 天）</b>' +
      '<button onclick="qualityRollup()" style="float:right">重算昨日</button>' +
      '<table class="mt"><tr><th>日期</th><th>触发</th><th>去重指纹</th><th>重复率</th><th>Incident</th><th>无人确认</th><th>MTTA</th><th>关闭</th><th>MTTR</th><th>通知</th><th>抑制率</th><th>误报代理</th></tr>' +
      (days.map((r) => `<tr>
        <td>${esc(r.day)}</td><td>${r.firing_transitions ?? 0}</td><td>${r.distinct_fingerprints ?? 0}</td>
        <td>${fmtPct(r.repeat_rate)}</td><td>${r.incidents_created ?? 0}</td><td>${fmtPct(r.unacked_rate)}</td>
        <td>${Math.round((r.mtta_seconds ?? 0) / 60)}m</td><td>${r.incidents_closed ?? 0}</td>
        <td>${Math.round((r.mttr_seconds ?? 0) / 60)}m</td><td>${r.notifications_total ?? 0}</td>
        <td>${fmtPct(r.suppress_rate)}</td><td>${fmtPct(r.false_positive_rate)}</td></tr>`).join("")
      || '<tr><td colspan="12" class="muted">暂无日滚存（worker 每小时补算，或点右侧重算）。</td></tr>') +
      "</table></div>";
  },
};

window.qualityRollup = async function () {
  try {
    await api("POST", "/policies/v1/quality/rollup");
    route();
  } catch (e) { alert("重算失败：" + e.message); }
};

// ---------------------------------------------------- usability helpers
let refreshTimer = null;
let toastTimer = null;

// One auto-refresh timer per view: leaving the view (route) must clear it, or
// a background page keeps polling the API forever.
function stopRefresh() {
  if (refreshTimer) { clearInterval(refreshTimer); refreshTimer = null; }
  const cb = document.getElementById("autoref");
  if (cb) cb.checked = false;
}
function startRefresh(fn, seconds) {
  stopRefresh();
  refreshTimer = setInterval(() => { if (!document.hidden) { fn(); } }, seconds * 1000);
  const cb = document.getElementById("autoref");
  if (cb) cb.checked = true;
}
function isAutoOn() {
  const cb = document.getElementById("autoref");
  return !!(cb && cb.checked);
}

// Transient status line for actions (ACK / 启停 / 创建), so a failed write is not
// silently swallowed and a successful one does not need a full page reload.
function toast(msg, isErr) {
  let el = document.getElementById("toast");
  if (!el) {
    el = document.createElement("div");
    el.id = "toast";
    document.body.appendChild(el);
  }
  el.textContent = msg;
  el.className = "toast" + (isErr ? " err" : "");
  el.style.opacity = "1";
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { el.style.opacity = "0"; }, 2800);
}

// ---------------------------------------------------------------- router
function route() {
  stopRefresh();
  const hash = location.hash || "#/";
  const parts = hash.slice(2).split("/");
  let viewName = parts[0] || "home";
  if (viewName === "incidents" && parts[1]) viewName = "incidentDetail";
  if (viewName === "alerts" && parts[1]) viewName = "alertDetail";
  const view = views[viewName] || views.home;
  document.querySelectorAll("#nav a").forEach((a) =>
    a.classList.toggle("active", a.dataset.view === (parts[0] || "home")));
  const main = document.getElementById("view");
  if (!state.token) {
    main.innerHTML = '<p class="error">请先登录（右上角输入平台令牌）。</p>';
    return;
  }
  view.render(main, parts[1]).catch((e) => {
    main.innerHTML = `<p class="error">加载失败：${esc(e.message)}</p>`;
  });
}

// The token input is type=password, so a paste that never landed looks exactly
// like a wrong token (both produce a bare 401). Fail loudly with the submitted
// length instead: measured on the 43 cluster deployment, the login POST went
// out with NO Authorization header (token_len=0) while the token itself was
// valid — the operator only saw "401".
function loginError(msg) {
  document.getElementById("login-error").textContent = msg || "";
}

document.getElementById("toggle-token").onclick = () => {
  const el = document.getElementById("token");
  const reveal = el.type === "password";
  el.type = reveal ? "text" : "password";
  document.getElementById("toggle-token").textContent = reveal ? "隐藏" : "显示";
};

document.getElementById("login").onsubmit = async (e) => {
  e.preventDefault();
  const raw = document.getElementById("token").value.trim();
  if (!raw) {
    setWho(null);
    loginError("输入框是空的：请先复制平台令牌再粘贴（48 位十六进制）");
    return;
  }
  state.token = raw;
  try {
    await api("GET", "/alerts/v1?page_size=1");
    setWho({ actor_id: "已登录", role: "ok" });
    loginError("");
    route();
  } catch (err) {
    setWho(null);
    loginError("登录失败：" + err.message + "（本次提交 " + raw.length + " 位，正确令牌为 48 位）");
  }
};

// ---------------------------------------------------------------- rules (P13)

// Metric alert rules: whitelisted metric + threshold + duration. The worker
// evaluates them against Prometheus and feeds the verdict back into the ingest
// pipeline, so a hit is an ordinary alert (same dedupe/correlation/notify).
views.rules = {
  async render(main) {
    let metrics = [];
    try {
      const cat = await api("GET", "/metrics/v1/catalog");
      metrics = cat.metrics || [];
    } catch (e) {
      metrics = [];
    }
    const opts = metrics.map((m) =>
      '<option value="' + esc(m.name) + '">' + esc(m.name) + " — " + esc(m.description) + "</option>").join("");
    main.innerHTML =
      '<div class="card"><b>新建指标规则</b>' +
      '<p class="muted">规则 = 白名单指标 + 比较条件 + 持续时间。命中后由 worker 评估并回灌统一告警链路，' +
      '与供应商推送使用同一套去重 / 关联 / 通知语义；PromQL 不接受前端输入。</p>' +
      '<form class="inline" id="rule-form">' +
      '<label>名称<input id="rf-name" required placeholder="如 摄入速率归零" style="width:160px"></label>' +
      '<label>指标<select id="rf-metric" style="max-width:320px">' + (opts || '<option value="">（指标中心不可用）</option>') + "</select></label>" +
      '<label>条件<select id="rf-cmp"><option value="gt">&gt;</option><option value="ge">≥</option>' +
      '<option value="lt">&lt;</option><option value="le">≤</option></select></label>' +
      '<label>阈值<input id="rf-thr" type="number" step="any" value="1" style="width:90px"></label>' +
      '<label>持续(秒)<input id="rf-for" type="number" value="60" min="0" max="3600" style="width:90px"></label>' +
      '<label>级别<select id="rf-sev"><option>WARNING</option><option>ERROR</option>' +
      '<option>CRITICAL</option><option>INFO</option></select></label>' +
      '<label>命名空间<input id="rf-ns" placeholder="可选" style="width:120px"></label>' +
      '<label>集群<input id="rf-cluster" placeholder="k3s43" style="width:110px"></label>' +
      '<button class="primary">创建</button></form>' +
      '<div id="rule-error" class="error"></div></div>' +
      '<div id="rule-list"><p class="muted">加载中…</p></div>';

    const err = (m) => { document.getElementById("rule-error").textContent = m || ""; };
    document.getElementById("rule-form").onsubmit = async (e) => {
      e.preventDefault();
      err("");
      const body = {
        name: document.getElementById("rf-name").value.trim(),
        metric: document.getElementById("rf-metric").value,
        comparator: document.getElementById("rf-cmp").value,
        threshold: parseFloat(document.getElementById("rf-thr").value),
        for_seconds: parseInt(document.getElementById("rf-for").value, 10) || 0,
        severity: document.getElementById("rf-sev").value,
        namespace: document.getElementById("rf-ns").value.trim(),
        cluster_id: document.getElementById("rf-cluster").value.trim(),
      };
      try {
        await api("POST", "/rules/v1", body);
        document.getElementById("rf-name").value = "";
        await loadRules();
      } catch (e2) {
        err("创建失败：" + e2.message);
      }
    };
    await loadRules();
  },
};

async function loadRules() {
  const box = document.getElementById("rule-list");
  if (!box) return;
  let rules = [];
  try {
    const res = await api("GET", "/rules/v1");
    rules = res.rules || [];
  } catch (e) {
    box.innerHTML = '<p class="error">规则列表不可用：' + esc(e.message) + "</p>";
    return;
  }
  if (!rules.length) {
    box.innerHTML = '<div class="card"><span class="muted">还没有规则。创建后 worker 每 30s 评估一次。</span></div>';
    return;
  }
  const ops = { gt: ">", ge: "≥", lt: "<", le: "≤" };
  const rows = rules.map((r) =>
    "<tr><td>" + esc(r.name) + "</td><td>" + esc(r.metric) + "</td>" +
    "<td>" + esc(ops[r.comparator] || r.comparator) + " " + esc(String(r.threshold)) + "</td>" +
    "<td>" + esc(String(r.for_seconds)) + "s</td><td>" + esc(r.severity) + "</td>" +
    "<td>" + (r.enabled ? '<span class="badge firing">启用</span>' : '<span class="badge resolved">停用</span>') + "</td>" +
    '<td><button data-toggle="' + esc(r.rule_id) + '" data-on="' + (r.enabled ? "0" : "1") + '">' +
    (r.enabled ? "停用" : "启用") + "</button> " +
    '<button data-del="' + esc(r.rule_id) + '">删除</button></td></tr>').join("");
  box.innerHTML = '<table><tr><th>名称</th><th>指标</th><th>条件</th><th>持续</th><th>级别</th><th>状态</th><th>操作</th></tr>' + rows + "</table>";
  box.querySelectorAll("button[data-toggle]").forEach((b) => {
    b.onclick = async () => {
      try {
        await api("PATCH", "/rules/v1/" + b.dataset.toggle, { enabled: b.dataset.on === "1" });
        await loadRules();
      } catch (e) { alert("操作失败：" + e.message); }
    };
  });
  box.querySelectorAll("button[data-del]").forEach((b) => {
    b.onclick = async () => {
      if (!confirm("删除该规则？")) return;
      try {
        await api("DELETE", "/rules/v1/" + b.dataset.del);
        await loadRules();
      } catch (e) { alert("删除失败：" + e.message); }
    };
  });
}

window.addEventListener("hashchange", route);
whoami().then(route);
