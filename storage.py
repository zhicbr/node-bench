import datetime
import json
import pathlib
import sqlite3

from config import BASE_DIR, get_app_data_dir

DB_PATH = get_app_data_dir() / "bench.db"
LEGACY_HISTORY_DIR = BASE_DIR / "history"


def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db():
    with _connect() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS runs (
                id TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                title TEXT NOT NULL,
                started_at TEXT NOT NULL,
                finished_at TEXT NOT NULL,
                duration_sec REAL NOT NULL DEFAULT 0,
                deep INTEGER NOT NULL DEFAULT 1,
                total INTEGER NOT NULL DEFAULT 0,
                done INTEGER NOT NULL DEFAULT 0,
                total_bytes INTEGER NOT NULL DEFAULT 0,
                targets_json TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS node_results (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
                started_at TEXT NOT NULL,
                provider TEXT NOT NULL,
                node_name TEXT NOT NULL,
                node_type TEXT,
                server TEXT,
                port TEXT,
                is_live INTEGER NOT NULL DEFAULT 0,
                score REAL NOT NULL DEFAULT 0,
                duration_sec REAL NOT NULL DEFAULT 0,
                bytes_used INTEGER NOT NULL DEFAULT 0,
                g204_code INTEGER,
                g204_ttfb REAL,
                google_ok INTEGER,
                google_total INTEGER,
                google_ttfb REAL,
                google_stdev REAL,
                openai_ok INTEGER,
                openai_total INTEGER,
                openai_ttfb REAL,
                openai_stdev REAL,
                chatgpt_code INTEGER,
                cf_mitigated INTEGER NOT NULL DEFAULT 0,
                ws_code INTEGER,
                ws_ttfb REAL,
                up_kbps REAL,
                up_source TEXT,
                dl_kbps REAL,
                exit_ip TEXT,
                error_flags_json TEXT NOT NULL DEFAULT '[]',
                raw_json TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_nr_run ON node_results(run_id);
            CREATE INDEX IF NOT EXISTS idx_nr_node ON node_results(provider, node_name, started_at);
            """
        )
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(node_results)")}
        if "stream_a_ok" in cols and "google_ok" not in cols:
            for old_c, new_c in [
                ("stream_a_ok", "google_ok"),
                ("stream_a_total", "google_total"),
                ("stream_a_ttfb", "google_ttfb"),
                ("stream_a_stdev", "google_stdev"),
                ("api_b_ok", "openai_ok"),
                ("api_b_total", "openai_total"),
                ("api_b_ttfb", "openai_ttfb"),
                ("api_b_stdev", "openai_stdev"),
                ("web_b_code", "chatgpt_code"),
            ]:
                conn.execute(f"ALTER TABLE node_results RENAME COLUMN {old_c} TO {new_c}")
    migrate_legacy_json()


def migrate_legacy_json():
    """Import any existing history/run_*.json files into SQLite once without duplicating."""
    if not LEGACY_HISTORY_DIR.exists():
        return
    files = sorted(LEGACY_HISTORY_DIR.glob("run_*.json"))
    if not files:
        return
    with _connect() as conn:
        existing_ids = {r["id"] for r in conn.execute("SELECT id FROM runs")}
    for fp in files:
        try:
            d = json.loads(fp.read_text(encoding="utf-8"))
            rid = str(d.get("id") or fp.stem)
            if rid in existing_ids:
                continue
            save_run(d)
            existing_ids.add(rid)
        except Exception:
            pass


def save_run(run_data: dict):
    rid = str(run_data["id"])
    started_at = run_data.get("started_at") or datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    finished_at = run_data.get("finished_at") or datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    results = run_data.get("results") or []

    with _connect() as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO runs
            (id, kind, title, started_at, finished_at, duration_sec, deep, total, done, total_bytes, targets_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                rid,
                run_data.get("kind", "batch"),
                run_data.get("title", ""),
                started_at,
                finished_at,
                float(run_data.get("duration_sec") or 0),
                1 if run_data.get("deep", True) else 0,
                int(run_data.get("total") or 0),
                int(run_data.get("done") or 0),
                int(run_data.get("total_bytes") or 0),
                json.dumps(run_data.get("targets") or {}, ensure_ascii=False),
            ),
        )
        conn.execute("DELETE FROM node_results WHERE run_id = ?", (rid,))
        for r in results:
            g204 = r.get("g204") or {}
            gg = r.get("google") or {}
            oa = r.get("openai") or {}
            cg = r.get("chatgpt") or {}
            ws = r.get("ws") or {}
            conn.execute(
                """
                INSERT INTO node_results (
                    run_id, started_at, provider, node_name, node_type, server, port, is_live,
                    score, duration_sec, bytes_used,
                    g204_code, g204_ttfb,
                    google_ok, google_total, google_ttfb, google_stdev,
                    openai_ok, openai_total, openai_ttfb, openai_stdev,
                    chatgpt_code, cf_mitigated, ws_code, ws_ttfb,
                    up_kbps, up_source, dl_kbps, exit_ip, error_flags_json, raw_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    rid,
                    started_at,
                    r.get("provider", ""),
                    r.get("node_name", ""),
                    r.get("type", ""),
                    r.get("server", ""),
                    str(r.get("port", "")),
                    1 if r.get("is_live") else 0,
                    float(r.get("score") or 0),
                    float(r.get("duration_sec") or 0),
                    int(r.get("bytes_used") or 0),
                    g204.get("code"),
                    g204.get("ttfb"),
                    gg.get("ok_count"),
                    gg.get("total_rounds"),
                    gg.get("avg_ttfb"),
                    gg.get("stdev_ttfb"),
                    oa.get("ok_count"),
                    oa.get("total_rounds"),
                    oa.get("avg_ttfb"),
                    oa.get("stdev_ttfb"),
                    cg.get("code"),
                    1 if cg.get("cf_mitigated") else 0,
                    ws.get("code"),
                    ws.get("ttfb"),
                    r.get("up_kbps"),
                    r.get("up_source", ""),
                    r.get("dl_kbps"),
                    r.get("exit_ip", ""),
                    json.dumps(r.get("error_flags") or [], ensure_ascii=False),
                    json.dumps(r, ensure_ascii=False),
                ),
            )


def list_runs() -> list[dict]:
    with _connect() as conn:
        rows = conn.execute(
            "SELECT * FROM runs ORDER BY started_at DESC, rowid DESC"
        ).fetchall()
        out = []
        for row in rows:
            top = conn.execute(
                "SELECT provider, node_name, score FROM node_results WHERE run_id = ? ORDER BY score DESC LIMIT 1",
                (row["id"],),
            ).fetchone()
            out.append({
                "id": row["id"],
                "file": row["id"],
                "title": row["title"],
                "started_at": row["started_at"],
                "duration_sec": row["duration_sec"],
                "done": row["done"],
                "total": row["total"],
                "total_bytes": row["total_bytes"],
                "top_node": f"[{top['provider']}] {top['node_name']} ({top['score']}分)" if top else "-",
            })
        return out


def get_run(run_id: str) -> dict | None:
    with _connect() as conn:
        row = conn.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
        if not row:
            return None
        nrows = conn.execute(
            "SELECT raw_json FROM node_results WHERE run_id = ? ORDER BY score DESC, id ASC",
            (run_id,),
        ).fetchall()
        return {
            "id": row["id"],
            "kind": row["kind"],
            "title": row["title"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
            "duration_sec": row["duration_sec"],
            "deep": bool(row["deep"]),
            "total": row["total"],
            "done": row["done"],
            "total_bytes": row["total_bytes"],
            "targets": json.loads(row["targets_json"]),
            "results": [json.loads(nr["raw_json"]) for nr in nrows],
        }


def delete_run(run_id: str) -> bool:
    with _connect() as conn:
        cur = conn.execute("DELETE FROM runs WHERE id = ?", (run_id,))
        return cur.rowcount > 0


def get_node_analytics(provider: str = "", query: str = "") -> list[dict]:
    """Aggregate historical performance & stability per (provider, node_name)."""
    with _connect() as conn:
        rows = conn.execute(
            """
            SELECT
                provider,
                node_name,
                COUNT(*) AS test_count,
                ROUND(AVG(score), 1) AS avg_score,
                ROUND(MIN(score), 1) AS min_score,
                ROUND(MAX(score), 1) AS max_score,
                ROUND(AVG(CASE WHEN google_ok > 0 THEN google_ttfb END), 3) AS avg_google_ttfb,
                ROUND(AVG(CASE WHEN openai_ok > 0 THEN openai_ttfb END), 3) AS avg_openai_ttfb,
                ROUND(AVG(up_kbps), 1) AS avg_up_kbps,
                ROUND(AVG(dl_kbps), 1) AS avg_dl_kbps,
                SUM(CASE WHEN (google_total IS NULL OR google_ok = google_total)
                          AND (openai_total IS NULL OR openai_ok = openai_total)
                          AND error_flags_json = '[]' THEN 1 ELSE 0 END) AS clean_count,
                SUM(CASE WHEN error_flags_json != '[]' THEN 1 ELSE 0 END) AS err_runs,
                MAX(started_at) AS last_tested
            FROM node_results
            GROUP BY provider, node_name
            ORDER BY avg_score DESC, test_count DESC
            """
        ).fetchall()
        out = []
        q_l = query.strip().lower()
        for r in rows:
            if provider and r["provider"] != provider:
                continue
            if q_l and q_l not in r["node_name"].lower() and q_l not in r["provider"].lower():
                continue
            tc = r["test_count"] or 1
            out.append({
                "provider": r["provider"],
                "node_name": r["node_name"],
                "test_count": tc,
                "avg_score": r["avg_score"],
                "min_score": r["min_score"],
                "max_score": r["max_score"],
                "clean_rate": round((r["clean_count"] or 0) * 100.0 / tc, 1),
                "err_runs": r["err_runs"] or 0,
                "avg_google_ttfb": r["avg_google_ttfb"],
                "avg_openai_ttfb": r["avg_openai_ttfb"],
                "avg_up_kbps": r["avg_up_kbps"],
                "avg_dl_kbps": r["avg_dl_kbps"],
                "last_tested": r["last_tested"],
            })
        return out


def get_node_timeline(provider: str, node_name: str) -> list[dict]:
    """Return chronological test history for one specific node."""
    with _connect() as conn:
        rows = conn.execute(
            """
            SELECT started_at, score, duration_sec, google_ok, google_total, google_ttfb,
                   openai_ok, openai_total, openai_ttfb, up_kbps, up_source, dl_kbps,
                   ws_code, ws_ttfb, exit_ip, error_flags_json
            FROM node_results
            WHERE provider = ? AND node_name = ?
            ORDER BY started_at DESC, id DESC
            LIMIT 100
            """,
            (provider, node_name),
        ).fetchall()
        return [
            {
                "started_at": r["started_at"],
                "score": r["score"],
                "duration_sec": r["duration_sec"],
                "google_ok": r["google_ok"],
                "google_total": r["google_total"],
                "google_ttfb": r["google_ttfb"],
                "openai_ok": r["openai_ok"],
                "openai_total": r["openai_total"],
                "openai_ttfb": r["openai_ttfb"],
                "up_kbps": r["up_kbps"],
                "up_source": r["up_source"],
                "dl_kbps": r["dl_kbps"],
                "ws_code": r["ws_code"],
                "ws_ttfb": r["ws_ttfb"],
                "exit_ip": r["exit_ip"],
                "error_flags": json.loads(r["error_flags_json"] or "[]"),
            }
            for r in rows
        ]
