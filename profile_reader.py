import datetime
import json
import re
import sqlite3
import yaml

from config import get_profile_dir

REGION_KEYWORDS = {
    "us": ["us", "usa", "美国", "美國", "美西", "美东", "洛杉矶", "圣何塞", "西雅图", "硅谷", "纽约"],
    "usa": ["us", "usa", "美国", "美國", "美西", "美东", "洛杉矶", "圣何塞", "西雅图", "硅谷", "纽约"],
    "美国": ["us", "usa", "美国", "美國", "美西", "美东", "洛杉矶", "圣何塞", "西雅图", "硅谷", "纽约"],
    "hk": ["hk", "香港", "港"],
    "香港": ["hk", "香港", "港"],
    "jp": ["jp", "日本", "东京", "東京", "大阪"],
    "日本": ["jp", "日本", "东京", "東京", "大阪"],
    "sg": ["sg", "新加坡", "狮城", "獅城"],
    "新加坡": ["sg", "新加坡", "狮城", "獅城"],
    "tw": ["tw", "台湾", "台灣", "台北"],
    "台湾": ["tw", "台湾", "台灣", "台北"],
    "uk": ["uk", "gb", "英国", "英國", "伦敦"],
    "gb": ["uk", "gb", "英国", "英國", "伦敦"],
    "英国": ["uk", "gb", "英国", "英國", "伦敦"],
    "kr": ["kr", "韩国", "韓國", "首尔"],
    "韩国": ["kr", "韩国", "韓國", "首尔"],
    "de": ["de", "德国", "德國", "法兰克福"],
    "德国": ["de", "德国", "德國", "法兰克福"],
    "fr": ["fr", "法国", "法國", "巴黎"],
    "法国": ["fr", "法国", "法國", "巴黎"],
    "ca": ["ca", "加拿大", "多伦多", "温哥华"],
    "加拿大": ["ca", "加拿大", "多伦多", "温哥华"],
    "au": ["au", "澳大利亚", "澳洲", "悉尼", "墨尔本"],
    "澳洲": ["au", "澳大利亚", "澳洲", "悉尼", "墨尔本"],
}

CODE_TO_ISO = {
    "us": "US", "usa": "US", "美国": "US",
    "hk": "HK", "香港": "HK",
    "jp": "JP", "日本": "JP",
    "sg": "SG", "新加坡": "SG",
    "tw": "TW", "台湾": "TW",
    "uk": "GB", "gb": "GB", "英国": "GB",
    "kr": "KR", "韩国": "KR",
    "de": "DE", "德国": "DE",
    "fr": "FR", "法国": "FR",
    "ca": "CA", "加拿大": "CA",
    "au": "AU", "澳洲": "AU",
}


def iso_to_flag(iso: str) -> str:
    iso = iso.upper()
    if len(iso) == 2 and iso.isalpha():
        return chr(0x1F1E6 + ord(iso[0]) - 65) + chr(0x1F1E6 + ord(iso[1]) - 65)
    return ""


def flag_to_iso(flag: str) -> str:
    if len(flag) == 2 and all(0x1F1E6 <= ord(c) <= 0x1F1FF for c in flag):
        return "".join(chr(ord(c) - 0x1F1E6 + 65) for c in flag).lower()
    return ""


def load_profile_state() -> dict:
    pdir = get_profile_dir()
    sp_path = pdir / "shared_preferences.json"
    db_path = pdir / "database.sqlite"
    prof_dir = pdir / "profiles"
    if not sp_path.exists() or not db_path.exists():
        raise FileNotFoundError(f"Profile data directory not found: {pdir}")

    sp = json.loads(sp_path.read_text(encoding="utf-8"))
    cfg = json.loads(sp.get("flutter.config", "{}"))
    current_profile_id = str(cfg.get("currentProfileId", ""))
    patch_cfg = cfg.get("patch" + "ClashConfig", {})
    listen_port = patch_cfg.get("mixed-port", 7890)
    mode = patch_cfg.get("mode", "rule")

    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        cols = [r[1] for r in conn.execute("PRAGMA table_info(profiles)")]
        rows = [dict(zip(cols, r)) for r in conn.execute('SELECT * FROM profiles ORDER BY "order" ASC')]
    finally:
        conn.close()

    profiles = []
    for rec in rows:
        pid = str(rec["id"])
        label = rec.get("label") or pid
        yp = prof_dir / f"{pid}.yaml"
        if not yp.exists():
            continue
        selected_map = {}
        if rec.get("selected_map"):
            try:
                selected_map = json.loads(rec["selected_map"])
            except Exception:
                selected_map = {}
        data = yaml.safe_load(yp.read_text(encoding="utf-8", errors="replace")) or {}
        items = data.get("proxies") or []
        dns_cfg = data.get("dns") or {}
        mtime = datetime.datetime.fromtimestamp(yp.stat().st_mtime).strftime("%Y-%m-%d %H:%M:%S")
        node_items = []
        for idx, pr in enumerate(items):
            name = pr.get("name", "")
            if not name:
                continue
            node_items.append({
                "idx": idx,
                "name": name,
                "type": pr.get("type", ""),
                "server": pr.get("server", ""),
                "port": pr.get("port", ""),
                "raw": pr,
            })
        profiles.append({
            "id": pid,
            "label": label,
            "is_active": pid == current_profile_id,
            "yaml_mtime": mtime,
            "selected_map": selected_map,
            "node_count": len(node_items),
            "nodes": node_items,
            "dns": dns_cfg,
        })

    return {
        "current_profile_id": current_profile_id,
        "listen_port": listen_port,
        "mode": mode,
        "profiles": profiles,
    }


def match_node_query(node_name: str, query: str) -> bool:
    q = (query or "").strip().lower()
    if not q:
        return True
    tokens = [t for t in re.split(r"[\s,|]+", q) if t]
    for tok in tokens:
        iso_from_flag = flag_to_iso(tok)
        key = iso_from_flag if iso_from_flag in REGION_KEYWORDS else tok
        if key in REGION_KEYWORDS:
            kws = REGION_KEYWORDS[key]
            iso = CODE_TO_ISO.get(key, "")
            flag = iso_to_flag(iso) if iso else ""
            matched = (flag and flag in node_name) or any(
                (re.search(rf"(?<![a-z]){re.escape(w)}(?![a-z])", node_name, re.I) if w.isascii() else (w in node_name))
                for w in kws
            )
            if not matched:
                return False
        else:
            if tok not in node_name.lower():
                return False
    return True
