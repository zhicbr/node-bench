import os
import pathlib

BASE_DIR = pathlib.Path(__file__).resolve().parent


def load_dotenv(env_path: pathlib.Path | None = None) -> dict[str, str]:
    path = env_path or (BASE_DIR / ".env")
    loaded: dict[str, str] = {}
    if not path.exists():
        return loaded
    for raw_line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip().strip('"').strip("'")
        if k:
            loaded[k] = v
    return loaded


def get_cfg(key: str, default: str = "") -> str:
    env = load_dotenv()
    val = env.get(key) or os.environ.get(key) or default
    return os.path.expandvars(val) if val else ""


def get_app_data_dir() -> pathlib.Path:
    custom = get_cfg("DATA_DIR")
    if custom:
        p = pathlib.Path(custom)
    else:
        local_app = os.environ.get("LOCALAPPDATA") or str(pathlib.Path.home() / "AppData" / "Local")
        p = pathlib.Path(local_app) / "NodeBench"
    p.mkdir(parents=True, exist_ok=True)
    return p


def get_profile_dir() -> pathlib.Path:
    custom = get_cfg("PROFILE_DIR")
    if custom:
        return pathlib.Path(custom)
    appdata = os.environ.get("APPDATA") or str(pathlib.Path.home() / "AppData" / "Roaming")
    return pathlib.Path(appdata) / "node-bench"


def resolve_runner_exe() -> pathlib.Path | None:
    raw = get_cfg("RUNNER_EXE")
    candidates = [pathlib.Path(raw)] if raw else []
    candidates.extend([BASE_DIR / "runner.exe"])
    for c in candidates:
        if c and c.exists() and c.is_file():
            return c
    return None
