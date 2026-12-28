"""Test voi server AF gia, khong can token that:  python integration_tests/mock_test.py"""
import json, os, re, subprocess, sys, tempfile, threading, time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WINDOW, WAIT = 2.0, "2.5"


def server(scen):
    st = {"last": {}, "n": {}, "act": 0, "peak": 0, "calls": []}; lock = threading.Lock()

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a): pass
        def send(self, code, b):
            self.send_response(code); self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b.encode())
        def do_GET(self):
            if self.path.startswith("/bigquery/"):
                own = [] if scen == "rong" else ["a1", "bad2", "a3", "a4", "pend", "loai", "khong_co_tren_af"]
                return self.send(200, json.dumps({"rows": [{"f": [{"v": a}]} for a in own]}))
            if self.path.startswith("/api/mng/apps"):
                with lock: st["list"] = c = st.get("list", 0) + 1
                if self.headers.get("Authorization") != "Bearer tok": return self.send(401, "unauthorized")
                if scen == "list_loi" or (scen == "list_tam" and c == 1): return self.send(429, "busy")
                off = int(re.search(r"offset=(\d+)", self.path).group(1))
                every = [("a1", "A1"), ("bad2", "B"), ("a3", "A3"), ("a4", "A4"), ("pend", "pend"), ("loai", "Loai"), ("cty_khac", "Cong ty khac")]
                return self.send(200, json.dumps({"data": [{"id": i, "attributes": {"name": n}} for i, n in every[off:off + 4]], "meta": {"total_items": 7}}))
            app, rep = re.search(r"/app/([^/]+)/(\w+)_by_date", self.path).groups(); k = (app, rep)
            with lock:
                st["act"] += 1; st["peak"] = max(st["peak"], st["act"]); now = time.time()
                gap = now - st["last"].get(k, 0); st["last"][k] = now; st["n"][k] = c = st["n"].get(k, 0) + 1; st["calls"].append(k)
            time.sleep(0.03); geo2 = k == ("bad2", "geo")
            if self.headers.get("Authorization") != "Bearer tok": code, b = 401, "unauthorized"
            elif scen == "down": code, b = 500, "err"
            elif scen == "busy" or gap < WINDOW or (scen == "perm" and geo2): code, b = 403, "Limit reached for country-daily-report"
            elif scen == "perm404" and geo2: code, b = 404, "<html>\n<b>a,b</b>\n</html>"
            elif scen == "tam" and geo2 and c == 1: code, b = 416, "Something went wrong. Please re-try in a minute"
            else: code, b = 200, "Date,Country,Total Cost\n2026-12-27,US,1\n2026-12-27,VN,2\n"
            with lock: st["act"] -= 1
            self.send(code, b)
    s = ThreadingHTTPServer(("127.0.0.1", 0), H); threading.Thread(target=s.serve_forever, daemon=True).start()
    return s, st


def run(scen, cmd, token="tok"):
    s, st = server(scen)
    with tempfile.TemporaryDirectory() as d:
        json.dump({"api_token": token, "bigquery_service_account": "{}", "excluded_app_ids": ["loai"], "number_days_backward": 62}, open(f"{d}/c.json", "w"))
        streams = [{"stream": {"name": n, "json_schema": {}, "supported_sync_modes": ["full_refresh", "incremental"]}, "sync_mode": "incremental",
                    "cursor_field": ["synced_at"], "destination_sync_mode": "append_dedup"} for n in ("partners_by_date", "geo_by_date", "app_sync_status")]
        json.dump({"streams": streams}, open(f"{d}/k.json", "w"))
        args = [sys.executable, "main.py", cmd] + ([] if cmd == "spec" else ["--config", f"{d}/c.json"]) + (["--catalog", f"{d}/k.json"] if cmd == "read" else [])
        p = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=80,
                           env={**os.environ, "AF_URL_BASE": f"http://127.0.0.1:{s.server_port}", "BQ_URL_BASE": f"http://127.0.0.1:{s.server_port}", "AF_RETRY_WAIT_SEC": WAIT, "PYTHONIOENCODING": "utf-8"})
    s.shutdown()
    return p, [json.loads(x) for x in p.stdout.splitlines() if x.startswith("{")], st


JOBS = {"spec": ("ok", "spec"), "discover": ("ok", "discover"), "ok": ("ok", "read"), "tam": ("tam", "read"), "perm": ("perm", "read"),
        "perm404": ("perm404", "read"), "down": ("down", "read"), "check": ("ok", "check"), "check_ban": ("busy", "check"),
        "check_sai_token": ("ok", "check", "x"), "check_rong": ("rong", "check"),
        "list_tam": ("list_tam", "read"), "list_loi": ("list_loi", "read")}
fail = 0


def ok(name, cond, extra=""):
    global fail
    fail += not cond; print("DAT " if cond else "HONG", name, "" if cond else extra)


if __name__ == "__main__":
    with ThreadPoolExecutor(min(len(JOBS), max(4, (os.cpu_count() or 8) // 2))) as ex:
        R = dict(zip(JOBS, ex.map(lambda a: run(*a), JOBS.values())))
    err = lambda k: (R[k][0].stdout[-900:] + R[k][0].stderr[-900:])
    typ = lambda k, t: [m[t.lower()] for m in R[k][1] if m["type"] == t]
    recs = lambda k, s: [r["data"] for r in typ(k, "RECORD") if r["stream"] == s]
    apps = lambda k, s: sorted({r["app_id"] for r in recs(k, s)})
    ok("spec", bool(typ("spec", "SPEC")), err("spec"))
    cat = typ("discover", "CATALOG"); ss = cat[0]["streams"] if cat else []
    ok("discover: 3 stream, incremental, co khoa chinh", len(ss) == 3 and all("incremental" in s["supported_sync_modes"] and s["source_defined_primary_key"] and "synced_at" in s["json_schema"]["properties"] for s in ss), err("discover"))
    allapps = ["a1", "a3", "a4", "bad2"]
    for k in ("ok", "tam", "list_tam"):
        ok(f"{k}: du 4 app, exit 0", R[k][0].returncode == 0 and apps(k, "geo_by_date") == allapps == apps(k, "partners_by_date"), err(k))
        ok(f"{k}: goi lan luot", R[k][2]["peak"] == 1)
        ok(f"{k}: bang trang thai toan ok", sorted((r["app_id"], r["status"]) for r in recs(k, "app_sync_status") if r["report"] == "app_list") == [("loai", "excluded"), ("pend", "pending")]
           and [(r["status"], r["records"]) for r in recs(k, "app_sync_status") if r["report"] != "app_list"] == [("ok", 2)] * 8)
    ok("synced_at giong nhau ca luot", len({r["data"]["synced_at"] for r in typ("ok", "RECORD")}) == 1)
    ok("moi stream 1 state truoc COMPLETE, dung so dong", [s["sourceStats"]["recordCount"] for s in typ("ok", "STATE")] == [8, 8, 10], str(typ("ok", "STATE")))
    for k in ("perm", "perm404"):
        ok(f"{k}: bo qua bad2, giu 3 app, exit 0", R[k][0].returncode == 0 and apps(k, "geo_by_date") == ["a1", "a3", "a4"], err(k))
        sk = [r for r in recs(k, "app_sync_status") if r["status"] == "skipped"]
        ok(f"{k}: bao dung app thieu", [(r["app_id"], r["report"]) for r in sk] == [("bad2", "geo_by_date")] and "THIEU DU LIEU: app bad2" in R[k][0].stdout, str(sk))
        ok(f"{k}: goi toi da 3 lan", R[k][2]["n"][("bad2", "geo")] == 3)
    ok("down: 3 app lien tiep loi thi hong ca luot", R["down"][0].returncode != 0 and "lien tiep" in R["down"][0].stdout, err("down"))

    for k, want in (("check", "SUCCEEDED"), ("check_ban", "SUCCEEDED"), ("check_sai_token", "FAILED"), ("check_rong", "FAILED")):
        c = [m["connectionStatus"] for m in R[k][1] if m["type"] == "CONNECTION_STATUS"]
        ok(f"{k}: {want}", bool(c) and c[0]["status"] == want, err(k))
    ok("check khong goi bao cao nao", not R["check"][2]["calls"] and not R["check_ban"][2]["calls"])
    ok("khong goi bao cao app cong ty khac / pending / loai tru", all({a for a, _ in r[2]["calls"]} <= set(allapps) for r in R.values()))
    ok("list_loi: hong ca luot, thu dung 3 lan, khong goi bao cao", R["list_loi"][0].returncode != 0 and R["list_loi"][2]["list"] == 3 and not R["list_loi"][2]["calls"], err("list_loi"))
    ok("khong lo token", all("Bearer tok" not in r[0].stdout + r[0].stderr for r in R.values()))
    print("HONG:", fail); sys.exit(bool(fail))
