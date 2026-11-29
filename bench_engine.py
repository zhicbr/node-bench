import datetime
import json
import pathlib
import shutil
import socket
import statistics
import subprocess
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
import yaml

from config import get_cfg, resolve_runner_exe
from profile_reader import load_profile_state
import storage

storage.init_db()


def pick_free_ports(count: int, start: int = 29400):
    ports = []
    p = start
    while len(ports) < count and p < 60000:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(("127.0.0.1", p))
                ports.append(p)
            except OSError:
                pass
        p += 1
    if len(ports) < count:
        raise RuntimeError("Not enough free local TCP ports")
    return ports


def curl_probe(proxy_port: int, url: str, method: str = "GET", post_bytes: int = 0,
               timeout: int = 8, include_headers: bool = False):
    fmt = (
        '{"code":%{http_code},"connect":%{time_connect},"appconnect":%{time_appconnect},'
        '"ttfb":%{time_starttransfer},"total":%{time_total},"up_speed":%{speed_upload},'
        '"dl_speed":%{speed_download},"size_dl":%{size_download},"size_up":%{size_upload}}'
    )
    cmd = ["curl.exe", "-sS", "--proxy", f"http://127.0.0.1:{proxy_port}", "--max-time", str(timeout), "-o", "NUL"]
    if include_headers:
        cmd.extend(["-D", "-", "-w", "\n__METRICS__:" + fmt])
    else:
        cmd.extend(["-w", fmt])
    stdin_data = None
    if method == "POST" and post_bytes > 0:
        cmd.extend(["-X", "POST", "-H", "Content-Type: application/octet-stream", "--data-binary", "@-"])
        stdin_data = b"a" * post_bytes
    cmd.append(url)
    t0 = time.perf_counter()
    try:
        r = subprocess.run(cmd, input=stdin_data, capture_output=True, timeout=timeout + 4)
    except subprocess.TimeoutExpired:
        return {
            "code": 0, "ttfb": 0, "total": timeout, "up_speed": 0, "dl_speed": 0,
            "size_dl": 0, "size_up": post_bytes, "rc": 28, "err": "timeout", "cf_mitigated": False,
        }
    dt = time.perf_counter() - t0
    out_text = r.stdout.decode("utf-8", errors="replace")
    err_text = r.stderr.decode("utf-8", errors="replace").strip()
    headers = ""
    metrics_json = out_text
    if include_headers and "\n__METRICS__:" in out_text:
        headers, metrics_json = out_text.rsplit("\n__METRICS__:", 1)
    try:
        m = json.loads(metrics_json.strip())
    except Exception:
        m = {
            "code": 0, "connect": 0, "appconnect": 0, "ttfb": 0, "total": dt,
            "up_speed": 0, "dl_speed": 0, "size_dl": 0, "size_up": 0,
        }
    m["rc"] = r.returncode
    m["err"] = err_text
    if include_headers:
        m["cf_mitigated"] = "cf-mitigated: challenge" in headers.lower()
    return m


def stream_probe(local_port: int, timeout: int = 12):
    url = get_cfg("PROBE_STREAM_URL")
    if not url:
        return {"ok_count": 0, "total_rounds": 0, "avg_ttfb": 0, "stdev_ttfb": 0, "bytes": 0, "rc": 0, "err": ""}
    fmt = '{"code":%{http_code},"ttfb":%{time_starttransfer},"total":%{time_total},"dl":%{size_download},"dl_speed":%{speed_download}}'
    cmd = [
        "curl.exe", "-sS",
        "--proxy", f"http://127.0.0.1:{local_port}",
        "--max-time", str(timeout),
        "-w", fmt + "\n",
        "-o", "NUL", url,
        "-o", "NUL", url,
        "-o", "NUL", url,
    ]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout + 4)
    except subprocess.TimeoutExpired:
        return {"ok_count": 0, "total_rounds": 3, "avg_ttfb": 0, "bytes": 0, "rc": 28, "err": "timeout", "items": []}
    lines = [ln.strip() for ln in r.stdout.splitlines() if ln.strip().startswith("{")]
    items = []
    for ln in lines:
        try:
            items.append(json.loads(ln))
        except Exception:
            pass
    ok_items = [x for x in items if x.get("code") in (200, 400, 401, 403, 404)]
    ttfbs = [x["ttfb"] for x in ok_items if x.get("ttfb", 0) > 0]
    total_bytes = sum(x.get("dl", 0) for x in items)
    return {
        "ok_count": len(ok_items),
        "total_rounds": 3,
        "avg_ttfb": round(statistics.mean(ttfbs), 3) if ttfbs else 0,
        "stdev_ttfb": round(statistics.stdev(ttfbs), 3) if len(ttfbs) > 1 else 0,
        "bytes": total_bytes,
        "rc": r.returncode,
        "err": r.stderr.strip(),
    }


def ws_probe(local_port: int, timeout: int = 8):
    url = get_cfg("PROBE_WS_URL")
    if not url:
        return {"code": 0, "ttfb": 0, "err": ""}
    cmd = [
        "curl.exe", "-sS", "-D", "-", "-o", "NUL", "--http1.1",
        "--proxy", f"http://127.0.0.1:{local_port}",
        "--max-time", str(timeout),
        "-H", "Connection: Upgrade",
        "-H", "Upgrade: websocket",
        "-H", "Sec-WebSocket-Version: 13",
        "-H", "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==",
        "-w", "\n__WS__:%{http_code} %{time_starttransfer}",
        url,
    ]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout + 3)
        last = r.stdout.splitlines()[-1] if r.stdout.strip() else ""
        if last.startswith("__WS__:"):
            parts = last[7:].split()
            return {"code": int(parts[0]), "ttfb": round(float(parts[1]), 3), "err": ""}
        return {"code": 0, "ttfb": 0, "err": r.stderr.strip()[:120]}
    except Exception as e:
        return {"code": 0, "ttfb": 0, "err": str(e)[:120]}


def classify_curl_error(rc: int, err: str) -> str:
    err_l = (err or "").lower()
    if rc == 56 or "connection was reset" in err_l:
        return "连接重置(rc=56)"
    if rc == 18 or "transfer closed" in err_l:
        return "传输半路断开(rc=18)"
    if rc == 35 or "schannel" in err_l or "ssl" in err_l:
        return "TLS握手失败(rc=35)"
    if rc == 52 or "empty reply" in err_l:
        return "空响应(rc=52)"
    if rc == 28 or "timed out" in err_l or err_l == "timeout":
        return "超时(rc=28)"
    if rc == 7 or "could not connect" in err_l:
        return "拒绝连接(rc=7)"
    return f"请求异常(rc={rc})"


def test_single_port(proxy_port: int, targets: dict, deep: bool, meta: dict):
    t_node_start = time.perf_counter()
    bytes_used = 0
    res = {
        "provider": meta.get("provider", ""),
        "node_name": meta.get("node_name", ""),
        "type": meta.get("type", ""),
        "server": meta.get("server", ""),
        "port": meta.get("port", ""),
        "is_live": meta.get("is_live", False),
        "g204": None,
        "google": None,
        "openai": None,
        "chatgpt": None,
        "ws": None,
        "up_kbps": None,
        "up_1m_sec": None,
        "up_source": "",
        "dl_kbps": None,
        "exit_ip": "",
        "error_flags": [],
        "bytes_used": 0,
        "duration_sec": 0.0,
        "score": 0.0,
    }

    health_url = get_cfg("PROBE_HEALTH_URL")
    if health_url:
        g204 = curl_probe(proxy_port, health_url, timeout=6)
        res["g204"] = {"code": g204["code"], "ttfb": round(g204["total"], 3), "err": g204["err"]}
    else:
        res["g204"] = {"code": 0, "ttfb": 0, "err": ""}

    # Google/Stream endpoint
    stream_url = get_cfg("PROBE_STREAM_URL")
    if targets.get("google", True) and stream_url:
        if deep:
            gs = stream_probe(proxy_port, timeout=12)
            bytes_used += gs.get("bytes", 0)
            res["google"] = gs
            if gs.get("rc", 0) != 0 or gs.get("err"):
                res["error_flags"].append("Google:" + classify_curl_error(gs.get("rc", 0), gs.get("err", "")))
            if gs["total_rounds"] > 0 and gs["ok_count"] < gs["total_rounds"]:
                res["error_flags"].append(f"Google流中断({gs['ok_count']}/{gs['total_rounds']})")
        else:
            gg = curl_probe(proxy_port, stream_url, timeout=8)
            bytes_used += gg.get("size_dl", 0)
            ok_c = 1 if gg["code"] in (200, 400, 401, 403, 404) else 0
            res["google"] = {
                "ok_count": ok_c, "total_rounds": 1, "avg_ttfb": round(gg["ttfb"], 3),
                "stdev_ttfb": 0, "bytes": gg.get("size_dl", 0), "rc": gg["rc"], "err": gg["err"],
            }
            if ok_c == 0:
                res["error_flags"].append("Google:" + classify_curl_error(gg["rc"], gg["err"]))

    # OpenAI / ChatGPT
    web_url = get_cfg("PROBE_WEB_URL")
    api_url = get_cfg("PROBE_API_URL")
    if targets.get("openai", True) and (api_url or web_url):
        if web_url:
            cg = curl_probe(proxy_port, web_url, timeout=8, include_headers=True)
            bytes_used += cg.get("size_dl", 0)
            res["chatgpt"] = {
                "code": cg["code"], "ttfb": round(cg["ttfb"], 3),
                "cf_mitigated": cg.get("cf_mitigated", False), "err": cg["err"],
            }
            if cg.get("cf_mitigated"):
                res["error_flags"].append("ChatGPT被CF盾")

        if api_url:
            rounds = 3 if deep else 1
            oa_items = [curl_probe(proxy_port, api_url, timeout=8) for _ in range(rounds)]
            ok_oa = [x for x in oa_items if x["code"] in (200, 401, 403, 404, 429)]
            ttfbs = [x["ttfb"] for x in ok_oa if x["ttfb"] > 0]
            last_err_item = next((x for x in reversed(oa_items) if x["code"] not in (200, 401, 403, 404, 429)), oa_items[-1])
            res["openai"] = {
                "ok_count": len(ok_oa), "total_rounds": rounds,
                "avg_ttfb": round(statistics.mean(ttfbs), 3) if ttfbs else 0,
                "stdev_ttfb": round(statistics.stdev(ttfbs), 3) if len(ttfbs) > 1 else 0,
                "err": last_err_item["err"] if len(ok_oa) < rounds else "",
            }
            if len(ok_oa) < rounds:
                res["error_flags"].append(f"OpenAI中断({len(ok_oa)}/{rounds})")
        if deep and get_cfg("PROBE_WS_URL"):
            res["ws"] = ws_probe(proxy_port, timeout=8)
            if res["ws"]["code"] == 0:
                res["error_flags"].append("WS握手失败")

    # Throughput
    up_url = get_cfg("PROBE_UP_URL")
    up_fb_url = get_cfg("PROBE_UP_FALLBACK_URL")
    down_url = get_cfg("PROBE_DOWN_URL")
    if targets.get("throughput", True) and deep and up_url:
        u128 = curl_probe(proxy_port, up_url, method="POST", post_bytes=131072, timeout=12)
        bytes_used += 131072
        if u128["code"] == 200:
            u1m = curl_probe(proxy_port, up_url, method="POST", post_bytes=1048576, timeout=15)
            bytes_used += 1048576
            if u1m["code"] == 200:
                res["up_kbps"] = round(u1m["up_speed"] / 1024, 1)
                res["up_1m_sec"] = round(u1m["total"], 2)
                res["up_source"] = "1MB"
            else:
                res["up_kbps"] = round(u128["up_speed"] / 1024, 1)
                res["up_source"] = "128KB"
            if down_url:
                d512 = curl_probe(proxy_port, down_url, timeout=12)
                bytes_used += d512.get("size_dl", 0)
                if d512["code"] == 200:
                    res["dl_kbps"] = round(d512["dl_speed"] / 1024, 1)
        elif up_fb_url:
            oa_up = curl_probe(proxy_port, up_fb_url, method="POST", post_bytes=131072, timeout=12)
            bytes_used += 131072
            if oa_up["code"] > 0:
                res["up_kbps"] = round(oa_up["up_speed"] / 1024, 1)
                res["up_source"] = "fb-128KB"
            else:
                res["error_flags"].append("上传失败")
        else:
            res["error_flags"].append("上传失败")

    ip_url = get_cfg("PROBE_IP_URL")
    if ip_url:
        ip_r = subprocess.run(
            ["curl.exe", "-sS", "--proxy", f"http://127.0.0.1:{proxy_port}", "--max-time", "5", ip_url],
            capture_output=True, text=True, timeout=8,
        )
        if ip_r.returncode == 0:
            res["exit_ip"] = ip_r.stdout.strip()

    res["bytes_used"] = bytes_used
    res["duration_sec"] = round(time.perf_counter() - t_node_start, 2)
    res["score"] = compute_score(res, targets, deep)
    return res


def compute_score(r: dict, targets: dict, deep: bool) -> float:
    """AI-oriented composite score (0-100): heavily rewards stream reliability, low jitter, and context upload speed."""
    score = 0.0
    if r["g204"] and r["g204"]["code"] == 204:
        score += 5.0

    # Google/agy (40 pts: 22 reliability + 18 latency/jitter)
    if targets.get("google", True) and r.get("google"):
        g = r["google"]
        if g["total_rounds"] > 0 and g["ok_count"] > 0:
            ratio = g["ok_count"] / g["total_rounds"]
            rel_pts = 22.0 * (ratio ** 2)
            lat = g["avg_ttfb"] or 5.0
            lat_pts = max(0.0, 18.0 - lat * 5.5 - g.get("stdev_ttfb", 0) * 6.0)
            score += rel_pts + lat_pts

    # OpenAI / ChatGPT (30 pts: 14 reliability + 11 latency/jitter + 3 ChatGPT + 2 WS)
    if targets.get("openai", True) and r.get("openai"):
        oa = r["openai"]
        if oa["total_rounds"] > 0 and oa["ok_count"] > 0:
            ratio = oa["ok_count"] / oa["total_rounds"]
            rel_pts = 14.0 * (ratio ** 2)
            lat = oa["avg_ttfb"] or 5.0
            lat_pts = max(0.0, 11.0 - lat * 3.5 - oa.get("stdev_ttfb", 0) * 4.0)
            score += rel_pts + lat_pts
        if r.get("chatgpt") and r["chatgpt"]["code"] > 0 and not r["chatgpt"].get("cf_mitigated"):
            score += 3.0
        if r["ws"] and r["ws"]["code"] in (101, 400, 401, 403, 404):
            score += max(0.0, 2.0 - r["ws"]["ttfb"] * 0.4)

    # Throughput (25 pts: 20 upload + 5 download; steep curve below 200 KB/s)
    if targets.get("throughput", True) and deep:
        up = r.get("up_kbps") or 0.0
        if up > 0:
            if up >= 800:
                up_pts = 17.0 + min(3.0, (up - 800.0) / 400.0 * 3.0)
            elif up >= 400:
                up_pts = 12.0 + (up - 400.0) / 400.0 * 5.0
            elif up >= 200:
                up_pts = 6.0 + (up - 200.0) / 200.0 * 6.0
            else:
                up_pts = (up / 200.0) * 6.0
            score += up_pts
        if r.get("dl_kbps"):
            score += min(5.0, (r["dl_kbps"] / 500.0) * 5.0)
    else:
        score = score * (100.0 / 75.0)

    for flag in r.get("error_flags", []):
        if "人机挑战" in flag or "CF" in flag:
            score -= 15.0
        elif any(k in flag for k in ("rc=35", "rc=56", "rc=18", "rc=52")):
            score -= 22.0
        elif "超时" in flag:
            score -= 15.0
    return round(max(0.0, min(100.0, score)), 1)


class BenchmarkManager:
    def __init__(self):
        self._lock = threading.Lock()
        self._jobs = {}

    def start_live_job(self, targets: dict):
        job_id = uuid.uuid4().hex[:10]
        state = load_profile_state()
        port = state["listen_port"]
        active_prof = next((p for p in state["profiles"] if p["is_active"]), None)
        label = active_prof["label"] if active_prof else f"本地 :{port}"
        sel = ", ".join(f"{k}:{v}" for k, v in (active_prof or {}).get("selected_map", {}).items()) or "当前活动节点"
        job = {
            "id": job_id,
            "kind": "live_port",
            "title": f"本地端口 :{port} 快速检测 ({label})",
            "status": "running",
            "started_at": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "start_ts": time.perf_counter(),
            "duration_sec": 0.0,
            "total": 1,
            "done": 0,
            "phase": f"正在直测本地 :{port}...",
            "targets": targets,
            "deep": True,
            "results": [],
            "total_bytes": 0,
            "cancelled": False,
            "error": None,
        }
        with self._lock:
            self._jobs[job_id] = job

        def run():
            try:
                r = test_single_port(port, targets, True, {
                    "provider": label,
                    "node_name": sel,
                    "type": "live",
                    "server": "127.0.0.1",
                    "port": port,
                    "is_live": True,
                })
                with self._lock:
                    job["results"] = [r]
                    job["done"] = 1
                    job["total_bytes"] = r["bytes_used"]
                    job["duration_sec"] = round(time.perf_counter() - job["start_ts"], 2)
                    job["status"] = "done"
                    job["phase"] = "完成"
                self._save_history(job)
            except Exception as e:
                with self._lock:
                    job["duration_sec"] = round(time.perf_counter() - job["start_ts"], 2)
                    job["status"] = "error"
                    job["error"] = str(e)

        threading.Thread(target=run, daemon=True).start()
        return job_id

    def start_batch_job(self, selections: list, targets: dict, deep: bool, query_desc: str = ""):
        """selections: list of {'profile_id': str, 'node_names': [str]}"""
        job_id = uuid.uuid4().hex[:10]
        state = load_profile_state()
        prof_map = {p["id"]: p for p in state["profiles"]}

        items = []
        extra_psn = []
        extra_psn_policy = {}
        extra_ns_policy = {}
        for p in state["profiles"]:
            fd = p.get("dns") or {}
            for item in (fd.get("proxy-server-nameserver") or []):
                if item not in extra_psn and str(item).startswith("http"):
                    extra_psn.append(item)
            for k, v in (fd.get("proxy-server-nameserver-policy") or {}).items():
                extra_psn_policy[k] = v
            for k, v in (fd.get("nameserver-policy") or {}).items():
                if not str(k).startswith("geosite:"):
                    extra_ns_policy[k] = v

        for sel in selections:
            p = prof_map.get(str(sel["profile_id"]))
            if not p:
                continue
            wanted = set(sel.get("node_names") or [])
            for n in p["nodes"]:
                if n["name"] in wanted:
                    cfg = dict(n["raw"])
                    uname = f"[{p['label']}] {n['name']}"
                    cfg["name"] = uname
                    items.append({
                        "provider": p["label"],
                        "node_name": n["name"],
                        "unique_name": uname,
                        "type": n["type"],
                        "server": n["server"],
                        "port": n["port"],
                        "cfg": cfg,
                    })

        if not items:
            raise ValueError("未选择任何有效节点")

        job = {
            "id": job_id,
            "kind": "batch",
            "title": f"{'完整压测' if deep else '轻量快筛'} ({len(items)} 节点)" + (f" · {query_desc}" if query_desc else ""),
            "status": "running",
            "started_at": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "start_ts": time.perf_counter(),
            "duration_sec": 0.0,
            "total": len(items),
            "done": 0,
            "phase": "正在启动隔离测速内核...",
            "targets": targets,
            "deep": deep,
            "results": [],
            "total_bytes": 0,
            "cancelled": False,
            "error": None,
        }
        with self._lock:
            self._jobs[job_id] = job

        def run():
            tmpdir = pathlib.Path(tempfile.mkdtemp(prefix="pnb_"))
            proc = None
            try:
                runner_exe = resolve_runner_exe()
                if not runner_exe:
                    raise RuntimeError("未找到测速内核！请在 .env 中设置 RUNNER_EXE")
                ports = pick_free_ports(len(items) + 2, 29400)
                ctrl_port, main_port = ports[0], ports[1]
                for it, lp in zip(items, ports[2:]):
                    it["local_port"] = lp

                listeners = [
                    {"name": f"in-{it['local_port']}", "type": "mixed", "port": it["local_port"], "listen": "127.0.0.1", "proxy": it["unique_name"]}
                    for it in items
                ]
                psn = ["https://doh.pub/dns-query", "https://dns.alidns.com/dns-query"] + [
                    x for x in extra_psn if x not in ("https://doh.pub/dns-query", "https://dns.alidns.com/dns-query")
                ]
                mcfg = {
                    "mixed-port": main_port,
                    "allow-lan": False,
                    "mode": "rule",
                    "log-level": "warning",
                    "ipv6": True,
                    "tcp-concurrent": True,
                    "unified-delay": True,
                    "external-controller": f"127.0.0.1:{ctrl_port}",
                    "dns": {
                        "enable": True,
                        "listen": "127.0.0.1:0",
                        "ipv6": False,
                        "default-nameserver": ["114.114.114.114"],
                        "enhanced-mode": "redir-host",
                        "proxy-server-nameserver": psn,
                        "proxy-server-nameserver-policy": extra_psn_policy,
                        "nameserver-policy": extra_ns_policy,
                        "nameserver": ["https://doh.pub/dns-query", "https://dns.alidns.com/dns-query"],
                    },
                    "listeners": listeners,
                    "proxies": [it["cfg"] for it in items],
                    "rules": ["MATCH,DIRECT"],
                }
                cfg_path = tmpdir / "config.yaml"
                cfg_path.write_text(yaml.safe_dump(mcfg, allow_unicode=True, sort_keys=False), encoding="utf-8")
                rt = subprocess.run([str(runner_exe), "-d", str(tmpdir), "-f", str(cfg_path), "-t"], capture_output=True, text=True)
                if rt.returncode != 0:
                    raise RuntimeError(f"配置校验失败: {rt.stderr or rt.stdout}")

                proc = subprocess.Popen([str(runner_exe), "-d", str(tmpdir), "-f", str(cfg_path)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                for _ in range(50):
                    try:
                        with socket.create_connection(("127.0.0.1", ctrl_port), timeout=0.3):
                            break
                    except OSError:
                        time.sleep(0.2)
                time.sleep(0.6)

                with self._lock:
                    job["phase"] = "正在并发初筛 / 测速..." if not deep else "正在顺序深度压测（避免节点互抢带宽）..."

                if not deep:
                    with ThreadPoolExecutor(max_workers=6) as ex:
                        futs = {
                            ex.submit(test_single_port, it["local_port"], targets, False, it): it
                            for it in items
                        }
                        for fut in as_completed(futs):
                            if job["cancelled"]:
                                break
                            r = fut.result()
                            with self._lock:
                                job["results"].append(r)
                                job["results"].sort(key=lambda x: x["score"], reverse=True)
                                job["done"] += 1
                                job["total_bytes"] += r["bytes_used"]
                else:
                    # Sequential in deep mode so nodes don't contend for bandwidth
                    for it in items:
                        if job["cancelled"]:
                            break
                        with self._lock:
                            job["phase"] = f"正在压测：{it['unique_name']}"
                        r = test_single_port(it["local_port"], targets, True, it)
                        with self._lock:
                            job["results"].append(r)
                            job["results"].sort(key=lambda x: x["score"], reverse=True)
                            job["done"] += 1
                            job["total_bytes"] += r["bytes_used"]

                with self._lock:
                    job["duration_sec"] = round(time.perf_counter() - job["start_ts"], 2)
                    job["status"] = "cancelled" if job["cancelled"] else "done"
                    job["phase"] = "已取消" if job["cancelled"] else "全部完成"
                self._save_history(job)
            except Exception as e:
                with self._lock:
                    job["duration_sec"] = round(time.perf_counter() - job["start_ts"], 2)
                    job["status"] = "error"
                    job["error"] = str(e)
                    job["phase"] = "出错"
            finally:
                if proc:
                    proc.terminate()
                    try:
                        proc.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                shutil.rmtree(tmpdir, ignore_errors=True)

        threading.Thread(target=run, daemon=True).start()
        return job_id

    def cancel_job(self, job_id: str):
        with self._lock:
            if job_id in self._jobs:
                self._jobs[job_id]["cancelled"] = True
                return True
        return False

    def get_job(self, job_id: str):
        with self._lock:
            j = self._jobs.get(job_id)
            if not j:
                return {}
            out = dict(j)
            if out.get("status") == "running" and "start_ts" in out:
                out["duration_sec"] = round(time.perf_counter() - out["start_ts"], 1)
            out.pop("start_ts", None)
            return out

    def _save_history(self, job: dict):
        payload = {
            "id": job["id"],
            "kind": job["kind"],
            "title": job["title"],
            "started_at": job["started_at"],
            "finished_at": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "duration_sec": job.get("duration_sec", 0.0),
            "targets": job["targets"],
            "deep": job["deep"],
            "total": job["total"],
            "done": job["done"],
            "total_bytes": job["total_bytes"],
            "results": job["results"],
        }
        storage.save_run(payload)

    def list_history(self):
        return storage.list_runs()

    def get_history_item(self, run_id: str):
        item = storage.get_run(run_id)
        if not item:
            raise FileNotFoundError("History record not found")
        return item

    def delete_history_item(self, run_id: str):
        return storage.delete_run(run_id)
