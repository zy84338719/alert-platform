#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Kylin Insights 告警评估器 —— 把评估结果写回 event.alert_event，使产品原生界面可见。

背景：kylin-insights-server（DeepFlow CE 谱系）只带告警的「表 + 策略同步 + 查询」，
没有评估器，event.alert_event 永远为空。本脚本补上评估环节。

设计：策略驱动，不写死检查项。读 insights.alarm_policy 的 query_params，形如
  {"DATABASE":..,"TABLE":..,"interval":60,"window_size":5,
   "QUERIES":[{"SELECT":"Min(metrics.x)*100 AS alias","WHERE":"1=1","GROUP_BY":"tag.host"}]}
（字段名里的点号在原库里带反引号）翻译成 ClickHouse SQL（ext_metrics 是数组列存储），
与 threshold_critical/error/warning 比对，按状态机写事件行：
进入或级别变化各写一行，恢复写 event_level=5。

用法：
  alarm_eval.py --dry-run     # 只打印将要写入的语句，不落库
  alarm_eval.py               # 真实评估并写回
"""
import json
import os
import re
import shlex
import sqlite3
import subprocess
import sys
import time
import urllib.request

BT = chr(96)  # 反引号

NS = "kylin-insights"
MYSQL_POD = "mysql-0"
CH_POD = "chi-clickhouse-default-shard1-replica1-0"
CH_DB = "kylin_insights_tenant"
CH_TABLE = "kylin_insights_collector_local"
ALERT_TABLE = "event.alert_event"
STATE_DB = os.environ.get("ALARM_EVAL_STATE", "/var/lib/ki-alarm-eval/state.db")
KUBECTL_TIMEOUT = 25
RECOVER_AFTER = int(os.environ.get("ALARM_RECOVER_AFTER", "2"))  # 连续 N 轮正常才写恢复
REARM_TICKS = int(os.environ.get("ALARM_REARM_TICKS", "3"))  # 恢复后冷却 N 轮，抑制抖动重新触发
TICK_SECONDS = 60

LEVEL_CRITICAL, LEVEL_ERROR, LEVEL_WARNING, LEVEL_NODATA, LEVEL_RECOVERED, LEVEL_INFO = 1, 2, 3, 4, 5, 6


def run(cmd):
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    out, err = p.communicate(timeout=KUBECTL_TIMEOUT + 10)
    return p.returncode, out.decode("utf-8", "replace"), err.decode("utf-8", "replace")


def mysql_rows(sql):
    inner = 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" -N --batch -e ' + shlex.quote(sql)
    rc, out, err = run(["kubectl", "-n", NS, "exec", MYSQL_POD, "--", "sh", "-c", inner])
    if rc != 0:
        raise RuntimeError("mysql failed: " + err.strip()[:300])
    return [l for l in out.split("\n") if l.strip("\r")]


def ch_run(sql):
    rc, out, err = run(["kubectl", "-n", NS, "exec", CH_POD, "-c", "clickhouse", "--",
                        "clickhouse-client", "-q", sql])
    if rc != 0:
        raise RuntimeError("clickhouse failed: " + err.strip()[:400])
    return out


def load_policies():
    sql = ("select id,name,level,state,ifnull(query_params,''),ifnull(threshold_critical,''),"
           "ifnull(threshold_error,''),ifnull(threshold_warning,''),monitoring_frequency,"
           "ifnull(target_field,''),agg,ifnull(data_level,''),ifnull(query_url,'') "
           "from insights.alarm_policy where deleted=0 and state=1 order by id")
    out = []
    for line in mysql_rows(sql):
        f = line.rstrip("\r").split("\t")
        if len(f) < 13:
            continue
        out.append({
            "id": int(f[0]), "name": f[1], "level": f[2], "state": f[3],
            "qp": f[4], "tc": f[5], "te": f[6], "tw": f[7],
            "freq": f[8], "target_field": f[9], "agg": f[10], "data_level": f[11], "url": f[12],
        })
    return out


AGG_RE = re.compile(r"(?i)\b(min|max|avg|sum|last|count)\(" + BT + r"([A-Za-z0-9_.\-]+)" + BT + r"\)")
TOKEN_RE = re.compile(BT + r"([A-Za-z0-9_.\-]+)" + BT)


def metric_expr(name):
    return "metrics_float_values[indexOf(metrics_float_names, '" + name.replace("'", "") + "')]"


def tag_expr(name):
    return "tag_values[indexOf(tag_names, '" + name.replace("'", "") + "')]"


def ch_ident(name):
    return BT + name + BT


def strip_bt(text):
    return re.sub(BT + r"([A-Za-z0-9_.\-]+)" + BT, r"\1", text)


def resolve_token(name):
    """`dispatcher.metrics.kernel_drops` / `metrics.x` / `tag.host` -> 数组列表达式。"""
    if ".metrics." in name:
        return metric_expr(name.split(".metrics.", 1)[1])
    if name.startswith("metrics."):
        return metric_expr(name[len("metrics."):])
    if name.startswith("tag."):
        return tag_expr(name[len("tag."):])
    if ".tag." in name:
        return tag_expr(name.split(".tag.", 1)[1])
    return name


def sanitize_alias(name):
    if ".metrics." in name:
        name = name.split(".metrics.", 1)[1]
    elif name.startswith("metrics."):
        name = name[len("metrics."):]
    elif name.startswith("tag."):
        name = name[len("tag."):]
    return re.sub(r"[^A-Za-z0-9_]", "_", name)


def translate_select(sel):
    """先切出 AS 别名（别名可能和指标同名），别名只做净化，不翻译成数组表达式。"""
    expr = sel.strip()
    alias = None
    m = re.match(r"(?is)^(.*?)\s+as\s+" + BT + r"([A-Za-z0-9_.\-]+)" + BT + r"\s*$", expr)
    if m:
        expr, alias = m.group(1), m.group(2)

    def wrap(mm):
        fn = mm.group(1).lower()
        body = resolve_token(mm.group(2))
        if fn == "last":
            return "argMax(" + body + ", time)"
        return fn + "(" + body + ")"

    out = AGG_RE.sub(wrap, expr)
    out = TOKEN_RE.sub(lambda mm: resolve_token(mm.group(1)), out)
    if alias:
        out = out + " AS " + BT + sanitize_alias(alias) + BT
    return out


def translate_group_by(gb):
    keys = []
    for part in [p.strip() for p in gb.split(",") if p.strip()]:
        m = re.match(BT + r"tag\.([A-Za-z0-9_.\-]+)" + BT + r"$", part)
        if m:
            keys.append(m.group(1))
        else:
            keys.append(strip_bt(part).strip(BT))
    return keys


def ch_str(v):
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def build_sql(qp):
    table = qp.get("TABLE") or ""
    interval = int(qp.get("interval") or 60)
    window = int(qp.get("window_size") or 1)
    q = (qp.get("QUERIES") or [{}])[0]
    sel = translate_select(q.get("SELECT") or "")
    if not sel:
        raise ValueError("empty SELECT")
    keys = translate_group_by(q.get("GROUP_BY") or "")
    # 分组标签在前、指标在最后：解析时 f[-1] 恒为数值，f[:len(keys)] 恒为标签
    select_parts = []
    group_parts = []
    for k in keys:
        select_parts.append(tag_expr(k) + " AS " + ch_ident(k))
        group_parts.append(ch_ident(k))
    select_parts.append(sel)
    where = (q.get("WHERE") or "1=1").strip()
    where = TOKEN_RE.sub(lambda m: resolve_token(m.group(1)), where)
    conds = ["time >= now() - " + str(interval * max(window, 1))]
    if table:
        conds.append("virtual_table_name = " + ch_str(table))
    if where and where != "1=1":
        conds.append("(" + where + ")")
    sql = "SELECT " + ", ".join(select_parts) + " FROM " + CH_DB + "." + CH_TABLE + " WHERE " + " AND ".join(conds)
    if group_parts:
        sql += " GROUP BY " + ", ".join(group_parts)
    return sql, keys


def parse_thr(raw):
    if not raw:
        return None
    try:
        obj = json.loads(raw)
    except Exception:
        return None
    op = str(obj.get("OP", "")).strip()
    try:
        val = float(obj.get("VALUE"))
    except Exception:
        return None
    return op, val


def match_thr(value, thr):
    if thr is None or value is None:
        return False
    op, val = thr
    table = {
        ">=": value >= val, "<=": value <= val, ">": value > val,
        "<": value < val, "==": value == val, "=": value == val, "!=": value != val,
    }
    return table.get(op, False)


def eval_level(value, pol):
    if match_thr(value, parse_thr(pol["tc"])):
        return LEVEL_CRITICAL
    if match_thr(value, parse_thr(pol["te"])):
        return LEVEL_ERROR
    if match_thr(value, parse_thr(pol["tw"])):
        return LEVEL_WARNING
    return LEVEL_RECOVERED


def open_state():
    d = os.path.dirname(STATE_DB)
    if d and not os.path.isdir(d):
        os.makedirs(d)
    conn = sqlite3.connect(STATE_DB, timeout=30)
    conn.execute("create table if not exists firing(policy_id integer, target_uid text, level integer, "
                 "first_seen integer, last_value real, primary key(policy_id, target_uid))")
    conn.execute("create table if not exists meta(k text primary key, v integer)")
    conn.execute("create table if not exists miss(policy_id integer, target_uid text, n integer, "
                 "primary key(policy_id, target_uid))")
    conn.execute("create table if not exists cooldown(policy_id integer, target_uid text, until integer, "
                 "primary key(policy_id, target_uid))")
    conn.execute("create table if not exists tagsent(field text, value text, primary key(field, value))")
    conn.execute("create table if not exists tagfield(field text primary key)")
    conn.commit()
    return conn


def bump_miss(conn, pid, tuid):
    row = conn.execute("select n from miss where policy_id=? and target_uid=?", (pid, tuid)).fetchone()
    n = (row[0] if row else 0) + 1
    conn.execute("insert or replace into miss(policy_id,target_uid,n) values(?,?,?)", (pid, tuid, n))
    return n


def clear_miss(conn, pid, tuid):
    conn.execute("delete from miss where policy_id=? and target_uid=?", (pid, tuid))


def in_cooldown(conn, pid, tuid, now):
    row = conn.execute("select until from cooldown where policy_id=? and target_uid=?", (pid, tuid)).fetchone()
    return bool(row and now < row[0])


def start_cooldown(conn, pid, tuid, now):
    conn.execute("insert or replace into cooldown(policy_id,target_uid,until) values(?,?,?)",
                 (pid, tuid, now + REARM_TICKS * TICK_SECONDS))


def next_id(conn, ts, analyzer_id=0):
    row = conn.execute("select v from meta where k='counter'").fetchone()
    counter = (row[0] if row else 0) + 1
    conn.execute("insert or replace into meta(k,v) values('counter',?)", (counter,))
    return (int(ts) << 32) | ((analyzer_id & 0x3FF) << 22) | (counter & 0x3FFFFF)


def mk_row(conn, pol, now, target_uid, keys, tag_vals, value, level, episode_start=None):
    return {
        "time": now, "_id": next_id(conn, now), "policy_id": pol["id"], "policy_type": 1,
        "alert_policy": pol["name"], "metric_value": value, "event_level": level,
        "target_tags": json.dumps(dict(zip(keys, tag_vals)), ensure_ascii=False),
        "tag_names_sql": "[" + ",".join(ch_str(k) for k in keys) + "]",
        "tag_values_sql": "[" + ",".join(ch_str(v) for v in tag_vals) + "]",
        "target_uid": target_uid,
        "tag_keys": list(keys),
        "tag_vals": list(tag_vals),
        "episode_start": int(episode_start or now),
    }


def write_events(rows, dry_run):
    if not rows:
        return 0
    cols = ("time,_id,policy_id,policy_type,alert_policy,metric_value,event_level,target_tags,"
            "tag_string_names,tag_string_values,tag_int_names,tag_int_values,_target_uid,"
            "_query_region,team_id,user_id")
    values = []
    for r in rows:
        values.append("(" + ",".join([
            str(r["time"]), str(r["_id"]), str(r["policy_id"]), str(r["policy_type"]),
            ch_str(r["alert_policy"]), repr(round(float(r["metric_value"]), 6)), str(r["event_level"]),
            ch_str(r["target_tags"]), r["tag_names_sql"], r["tag_values_sql"], "[]", "[]",
            ch_str(r["target_uid"]), "''", "1", "1",
        ]) + ")")
    sql = "INSERT INTO " + ALERT_TABLE + " (" + cols + ") VALUES " + ", ".join(values)
    if not dry_run:
        WRITTEN.extend(rows)
    if dry_run:
        print("[dry-run] " + sql[:500] + ("..." if len(sql) > 500 else ""))
        return len(rows)
    ch_run(sql)
    return len(rows)


WRITTEN = []

PLATFORM_CONF = os.environ.get("ALARM_PLATFORM_CONF", "/opt/ki-alarm-eval/platform.json")
LEVEL_SEV = {1: "critical", 2: "error", 3: "warning", 4: "warning", 5: "warning", 6: "info"}


def load_platform():
    try:
        with open(PLATFORM_CONF) as f:
            c = json.load(f)
        if c.get("enabled") and c.get("url") and c.get("token"):
            return c
    except Exception:
        pass
    return None


def am_alert(row, status):
    tags = dict(zip(row.get("tag_keys", []), row.get("tag_vals", [])))
    host = tags.get("host", "")
    starts = int(row.get("episode_start") or row["time"])
    return {
        "status": status,
        "labels": {
            "alertname": row["alert_policy"],
            "cluster": "kylin106",
            "namespace": "kylin-insights",
            "severity": LEVEL_SEV.get(row["event_level"], "warning"),
            "uid": "%s|%s" % (row["policy_id"], row["target_uid"]),
            "policy_id": str(row["policy_id"]),
            "host": host,
            "instance": host or "kylin-insights",
            "source": "kylin-insights-server",
        },
        "annotations": {
            "summary": "%s (%s)" % (row["alert_policy"], host or "global"),
            "metric_value": str(round(float(row["metric_value"]), 3)),
            "event_level": str(row["event_level"]),
        },
        "startsAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(starts)),
        "endsAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(row["time"])) if status == "resolved" else "0001-01-01T00:00:00Z",
    }


def push_alerts(alerts, cfg, dry_run):
    """把事件按 Alertmanager webhook 格式推给 alert-platform。"""
    if not alerts or not cfg:
        return 0
    body = json.dumps({"version": "4", "status": "firing", "receiver": "kylin-insights", "alerts": alerts}).encode("utf-8")
    url = cfg["url"].rstrip("/") + "/ingest/external/alertmanager/v1/events"
    if dry_run:
        print("[dry-run] push %d alerts -> %s" % (len(alerts), url))
        return len(alerts)
    req = urllib.request.Request(url, data=body, method="POST")
    req.add_header("Content-Type", "application/json")
    req.add_header("Authorization", "Bearer " + cfg["token"])
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            code = resp.getcode()
    except Exception as e:
        print("push failed: " + str(e)[:200])
        return 0
    return len(alerts) if 200 <= code < 300 else 0


def write_flow_tags(conn, rows, dry_run):
    """同步 flow_tag 索引，等价于 ingester 的 GenerateNewFlowTags：
    每个标签写一行 field，每个 (field,value) 写一行 field_value。"""
    if not rows:
        return 0
    now = int(time.time())
    new_fields, new_values = [], []
    for r in rows:
        for k, v in zip(r.get("tag_keys", []), r.get("tag_vals", [])):
            if not conn.execute("select 1 from tagfield where field=?", (k,)).fetchone() and k not in new_fields:
                new_fields.append(k)
            if not conn.execute("select 1 from tagsent where field=? and value=?", (k, v)).fetchone() and (k, v) not in new_values:
                new_values.append((k, v))
    stmts = []
    for k in new_fields:
        stmts.append("INSERT INTO flow_tag.alert_event_custom_field "
                     "(time," + BT + "table" + BT + ",vpc_id,pod_ns_id,field_type,field_name,field_value_type,team_id) "
                     "VALUES (%d,'alert_event',0,0,'tag',%s,'string',1)" % (now, ch_str(k)))
    for k, v in new_values:
        stmts.append("INSERT INTO flow_tag.alert_event_custom_field_value "
                     "(time," + BT + "table" + BT + ",vpc_id,pod_ns_id,field_type,field_name,field_value_type,team_id,field_value,count) "
                     "VALUES (%d,'alert_event',0,0,'tag',%s,'string',1,%s,1)" % (now, ch_str(k), ch_str(v)))
    if dry_run:
        if stmts:
            print("[dry-run] flow_tag: " + str(len(stmts)) + " rows, e.g. " + stmts[0][:200])
        return len(stmts)
    for s in stmts:
        ch_run(s)
    # 落库成功后再记账，避免 CH 报错时永久丢标签
    for k in new_fields:
        conn.execute("insert or replace into tagfield(field) values(?)", (k,))
    for k, v in new_values:
        conn.execute("insert or replace into tagsent(field,value) values(?,?)", (k, v))
    return len(stmts)


def main():
    global STATE_DB
    dry_run = "--dry-run" in sys.argv
    verbose = "--verbose" in sys.argv
    only = set()
    for i, a in enumerate(sys.argv):
        if a == "--only" and i + 1 < len(sys.argv):
            only = set(int(x) for x in sys.argv[i + 1].split(",") if x.strip().isdigit())
    if dry_run:
        STATE_DB = "/tmp/ki-alarm-eval-dry.db"
    conn = open_state()
    if "--baseline" in sys.argv:
        hours = 6
        for i, a in enumerate(sys.argv):
            if a == "--baseline" and i + 1 < len(sys.argv) and sys.argv[i + 1].isdigit():
                hours = int(sys.argv[i + 1])
        print("policy\tid\tname\tn\tp50\tp95\tp99\tmax\tthr")
        for pol in load_policies():
            try:
                qp = json.loads(pol["qp"]) if pol["qp"] else {}
            except Exception:
                continue
            if not isinstance(qp, dict) or not qp.get("QUERIES"):
                continue
            try:
                sql, keys = build_sql(qp)
                sql = re.sub(r"time >= now\(\) - \d+", "time >= now() - %d" % (hours * 3600), sql, count=1)
                if " GROUP BY " in sql:
                    sql = sql.replace("SELECT ", "SELECT toStartOfInterval(time, toIntervalMinute(1)) AS b, ", 1)
                    sql = sql.replace(" GROUP BY ", " GROUP BY b, ", 1)
                else:
                    sql = sql.replace("SELECT ", "SELECT toStartOfInterval(time, toIntervalMinute(1)) AS b, ", 1)
                    sql += " GROUP BY b"
                out = ch_run(sql)
            except Exception as ex:
                print("%s\t%s\t%s\tERR\t%s" % (pol["id"], pol["id"], pol["name"], str(ex)[:60]))
                continue
            vals = []
            for line in out.split("\n"):
                if not line.strip():
                    continue
                try:
                    vals.append(float(line.split("\t")[-1]))
                except Exception:
                    pass
            if not vals:
                continue
            vals.sort()
            def q(f):
                return vals[min(len(vals) - 1, int(len(vals) * f))]
            thr = pol["tc"] or pol["te"] or pol["tw"]
            print("%d\t%d\t%s\t%d\t%s\t%s\t%s\t%s\t%s" % (
                pol["id"], pol["id"], pol["name"], len(vals), q(0.5), q(0.95), q(0.99), vals[-1], thr))
        return
    if "--push-test" in sys.argv:
        cfg = load_platform()
        if not cfg:
            print("no platform config at " + PLATFORM_CONF)
            return
        now = int(time.time())
        base = {"policy_id": 9999, "alert_policy": "接入自检 Kylin 链路", "target_uid": "host=__push_test__",
                "tag_keys": ["host"], "tag_vals": ["__push_test__"], "metric_value": 1.0, "event_level": 3,
                "time": now, "episode_start": now - 60}
        n1 = push_alerts([am_alert(base, "firing")], cfg, dry_run)
        rec = dict(base)
        rec["event_level"] = LEVEL_RECOVERED
        rec["time"] = now
        n2 = push_alerts([am_alert(rec, "resolved")], cfg, dry_run)
        print(json.dumps({"firing": n1, "resolved": n2}, ensure_ascii=False))
        return
    if "--backfill-tags" in sys.argv:
        out = ch_run("select arrayJoin(arrayZip(tag_string_names, tag_string_values)) as p from event.alert_event")
        pairs = []
        for line in out.split("\n"):
            m = re.match(r"^\('(.*?)','(.*?)'\)$", line.strip())
            if m:
                pairs.append((m.group(1), m.group(2)))
        n = write_flow_tags(conn, [{"tag_keys": [k], "tag_vals": [v]} for k, v in pairs], dry_run)
        conn.commit()
        print(json.dumps({"backfill_pairs": len(pairs), "flow_tag_rows": n, "dry_run": dry_run}, ensure_ascii=False))
        return
    policies = load_policies()
    now = int(time.time())
    emitted = 0
    seen = set()
    stats = {"evaluated": 0, "unsupported": 0, "fired": 0, "recovered": 0, "rows": 0}
    for pol in policies:
        try:
            qp = json.loads(pol["qp"]) if pol["qp"] else {}
        except Exception:
            qp = {}
        if not isinstance(qp, dict) or not qp.get("QUERIES"):
            stats["unsupported"] += 1
            continue
        if only and pol["id"] not in only:
            continue
        try:
            sql, keys = build_sql(qp)
            out = ch_run(sql)
        except Exception as e:
            print("policy " + str(pol["id"]) + " (" + pol["name"] + ") query failed: " + str(e)[:160])
            print("  SQL: " + (sql if "sql" in locals() else "?"))
            continue
        stats["evaluated"] += 1
        if verbose:
            vals = []
            for row in out.split("\n"):
                if not row.strip():
                    continue
                try:
                    vals.append(float(row.split("\t")[-1]))
                except Exception:
                    pass
            vmax = max(vals) if vals else None
            print("policy %s %s rows=%d max=%s thr=%s/%s/%s" % (
                pol["id"], pol["name"], len(vals), ("%.3f" % vmax) if vmax is not None else "-",
                pol["tc"] or "-", pol["te"] or "-", pol["tw"] or "-"))
        for line in out.split("\n"):
            line = line.rstrip("\r")
            if not line.strip():
                continue
            f = line.split("\t")
            if len(f) < len(keys) + 1:
                continue
            try:
                value = float(f[-1])
            except Exception:
                continue
            tag_vals = f[:len(keys)]
            target_uid = "|".join(k + "=" + v for k, v in zip(keys, tag_vals)) or "global"
            level = eval_level(value, pol)
            seen.add((pol["id"], target_uid))
            prev = conn.execute("select level, first_seen from firing where policy_id=? and target_uid=?",
                                (pol["id"], target_uid)).fetchone()
            if level == LEVEL_RECOVERED:
                if prev:
                    # 连续 RECOVER_AFTER 轮正常才判恢复，避免指标抖动时每轮写一对触发/恢复
                    if bump_miss(conn, pol["id"], target_uid) >= RECOVER_AFTER:
                        stats["recovered"] += 1
                        emitted += write_events([mk_row(conn, pol, now, target_uid, keys, tag_vals, value, LEVEL_RECOVERED, prev[1])], dry_run)
                        conn.execute("delete from firing where policy_id=? and target_uid=?", (pol["id"], target_uid))
                        clear_miss(conn, pol["id"], target_uid)
                        start_cooldown(conn, pol["id"], target_uid, now)
                continue
            if in_cooldown(conn, pol["id"], target_uid, now):
                continue  # 刚恢复过，冷却期内不重新触发
            stats["fired"] += 1
            clear_miss(conn, pol["id"], target_uid)
            if not prev or int(prev[0]) != level:
                emitted += write_events([mk_row(conn, pol, now, target_uid, keys, tag_vals, value, level, int(prev[1]) if prev else now)], dry_run)
                conn.execute("insert or replace into firing(policy_id,target_uid,level,first_seen,last_value) "
                             "values(?,?,?,?,?)",
                             (pol["id"], target_uid, level, int(prev[1]) if prev else now, value))
            else:
                conn.execute("update firing set last_value=? where policy_id=? and target_uid=?",
                             (value, pol["id"], target_uid))
    for pid, tuid, lvl, fs, lv in conn.execute("select policy_id,target_uid,level,first_seen,last_value from firing").fetchall():
        if (pid, tuid) in seen:
            continue
        pol = next((p for p in policies if p["id"] == pid), None)
        if pol is None:
            continue
        if bump_miss(conn, pid, tuid) < RECOVER_AFTER:
            continue
        clear_miss(conn, pid, tuid)
        start_cooldown(conn, pid, tuid, now)
        stats["recovered"] += 1
        tags = {}
        for kv in tuid.split("|"):
            if "=" in kv:
                k, v = kv.split("=", 1)
                tags[k] = v
        row = {"time": now, "_id": next_id(conn, now), "policy_id": pid, "policy_type": 1,
               "alert_policy": pol["name"], "metric_value": lv or 0.0, "event_level": LEVEL_RECOVERED,
               "target_tags": json.dumps(tags, ensure_ascii=False),
               "tag_names_sql": "[]", "tag_values_sql": "[]", "target_uid": tuid,
               "tag_keys": [], "tag_vals": [], "episode_start": int(fs)}
        emitted += write_events([row], dry_run)
        conn.execute("delete from firing where policy_id=? and target_uid=?", (pid, tuid))
    conn.execute("delete from cooldown where until < ?", (now - 3600,))  # 过期冷却自动清
    conn.commit()
    stats["flow_tag_rows"] = write_flow_tags(conn, WRITTEN, dry_run)
    cfg = load_platform()
    stats["platform_pushed"] = push_alerts(
        [am_alert(r, "resolved" if r["event_level"] == LEVEL_RECOVERED else "firing") for r in WRITTEN],
        cfg, dry_run)
    conn.commit()
    stats["rows"] = emitted
    print(json.dumps({"policies": len(policies), "stats": stats, "dry_run": dry_run}, ensure_ascii=False))


if __name__ == "__main__":
    main()
