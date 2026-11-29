import argparse
import http.server
import json
import pathlib
import socket
import threading
import urllib.parse
import webbrowser

from bench_engine import BenchmarkManager
from config import get_profile_dir, resolve_runner_exe
from profile_reader import load_profile_state, match_node_query
import storage

BASE_DIR = pathlib.Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
MANAGER = BenchmarkManager()


class QuietThreadingHTTPServer(http.server.ThreadingHTTPServer):
    def handle_error(self, request, client_address):
        import sys
        _, exc, _ = sys.exc_info()
        if isinstance(exc, (ConnectionAbortedError, ConnectionResetError, BrokenPipeError)):
            return
        super().handle_error(request, client_address)


class BenchHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def _send_bytes(self, raw: bytes, content_type: str, status: int = 200, no_store: bool = False):
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(raw)))
            if no_store:
                self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError):
            pass

    def _send_json(self, obj, status=200):
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self._send_bytes(raw, "application/json; charset=utf-8", status=status, no_store=True)

    def _read_json(self):
        n = int(self.headers.get("Content-Length", "0"))
        if n <= 0:
            return {}
        return json.loads(self.rfile.read(n).decode("utf-8"))

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        if path == "/" or path == "/index.html":
            html = (STATIC_DIR / "index.html").read_bytes()
            self._send_bytes(html, "text/html; charset=utf-8")
            return

        if path == "/api/state":
            try:
                st = load_profile_state()
                clean_profiles = []
                for p in st["profiles"]:
                    cp = dict(p)
                    cp.pop("dns", None)
                    cp["nodes"] = [{k: v for k, v in n.items() if k != "raw"} for n in p["nodes"]]
                    clean_profiles.append(cp)
                st["profiles"] = clean_profiles
                runner = resolve_runner_exe()
                st["env_info"] = {
                    "profile_dir": str(get_profile_dir()),
                    "db_path": str(storage.DB_PATH),
                    "runner_exe": str(runner) if runner else "",
                }
            except Exception as e:
                self._send_json({"ok": False, "error": str(e)}, 500)
                return
            self._send_json({"ok": True, "data": st})
            return

        if path == "/api/filter":
            qs = urllib.parse.parse_qs(parsed.query)
            q = (qs.get("q") or [""])[0]
            st = load_profile_state()
            matched = {}
            for p in st["profiles"]:
                matched[p["id"]] = [n["name"] for n in p["nodes"] if match_node_query(n["name"], q)]
            self._send_json({"ok": True, "matched": matched})
            return

        if path.startswith("/api/job/"):
            jid = path.split("/")[-1]
            job = MANAGER.get_job(jid)
            if not job:
                self._send_json({"ok": False, "error": "job not found"}, 404)
            else:
                self._send_json({"ok": True, "data": job})
            return

        if path == "/api/analytics":
            qs = urllib.parse.parse_qs(parsed.query)
            prov = (qs.get("provider") or [""])[0]
            q = (qs.get("q") or [""])[0]
            self._send_json({"ok": True, "items": storage.get_node_analytics(prov, q)})
            return

        if path == "/api/analytics/node":
            qs = urllib.parse.parse_qs(parsed.query)
            prov = (qs.get("provider") or [""])[0]
            node = (qs.get("node") or [""])[0]
            self._send_json({"ok": True, "items": storage.get_node_timeline(prov, node)})
            return

        if path == "/api/history":
            self._send_json({"ok": True, "items": MANAGER.list_history()})
            return

        if path.startswith("/api/history/"):
            fname = urllib.parse.unquote(path.split("/")[-1])
            try:
                item = MANAGER.get_history_item(fname)
                self._send_json({"ok": True, "data": item})
            except FileNotFoundError:
                self._send_json({"ok": False, "error": "not found"}, 404)
            return

        self.send_error(404)

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        try:
            body = self._read_json()
        except Exception:
            body = {}

        if path == "/api/bench/live":
            targets = body.get("targets") or {"google": True, "openai": True, "throughput": True}
            jid = MANAGER.start_live_job(targets)
            self._send_json({"ok": True, "job_id": jid})
            return

        if path == "/api/bench/start":
            selections = body.get("selections") or []
            targets = body.get("targets") or {"google": True, "openai": True, "throughput": True}
            deep = bool(body.get("deep", True))
            qdesc = body.get("query_desc", "")
            try:
                jid = MANAGER.start_batch_job(selections, targets, deep, qdesc)
                self._send_json({"ok": True, "job_id": jid})
            except Exception as e:
                self._send_json({"ok": False, "error": str(e)}, 400)
            return

        if path.startswith("/api/bench/cancel/"):
            jid = path.split("/")[-1]
            ok = MANAGER.cancel_job(jid)
            self._send_json({"ok": ok})
            return

        if path.startswith("/api/history/delete/"):
            fname = urllib.parse.unquote(path.split("/")[-1])
            ok = MANAGER.delete_history_item(fname)
            self._send_json({"ok": ok})
            return

        self.send_error(404)


def pick_port(preferred: int = 18790):
    for p in [preferred] + list(range(18791, 18850)):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(("127.0.0.1", p))
                return p
            except OSError:
                pass
    raise RuntimeError("No free port for UI server")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=18790)
    parser.add_argument("--no-browser", action="store_true")
    args = parser.parse_args()

    port = pick_port(args.port)
    server = QuietThreadingHTTPServer(("127.0.0.1", port), BenchHandler)
    url = f"http://127.0.0.1:{port}/"
    print(f"Node Bench running at {url}")
    print("Close this window or press Ctrl+C to exit.")
    if not args.no_browser:
        threading.Timer(0.5, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
