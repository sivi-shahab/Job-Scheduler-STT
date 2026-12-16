"""Pembaca konfigurasi bersama untuk scheduler_jobs.py (scheduler),
refresh_recording_tms_api.py (Job 1) dan process_recording.py (Job 2).

Parameter lama wajib ada di .env, tanpa default di kode (env(), env_int(), ...).
Key baru yang ditambahkan belakangan dibaca lewat env_opt*() dengan default,
supaya .env / ConfigMap lama yang belum memuatnya tetap jalan. File ini harus
berada satu folder dengan script yang memakainya. Env yang sudah ada (mis.
diwarisi dari scheduler, atau dari container) tidak ditimpa oleh .env.

Sengaja tanpa python-dotenv supaya tidak butuh dependency tambahan di server
air-gapped.
"""
import os
import sys
from pathlib import Path
from typing import Optional

ENV_FILE = Path(__file__).resolve().parent / ".env"


def _load_env_file(path: Path):
    """Baca KEY=VALUE dari .env ke os.environ."""
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip().removeprefix("export ").strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        os.environ.setdefault(key, val)


_load_env_file(ENV_FILE)


def env(key: str) -> str:
    """Nilai wajib. Key yang hilang langsung menghentikan script."""
    try:
        return os.environ[key]
    except KeyError:
        sys.exit(f"Konfigurasi '{key}' tidak ada di {ENV_FILE} maupun environment")


def env_int(key: str) -> int:
    return int(env(key))


def env_float(key: str) -> float:
    return float(env(key))


def env_bool(key: str) -> bool:
    return env(key).strip().lower() in ("1", "true", "yes")


def env_list(key: str) -> list[str]:
    """Daftar dipisah koma (spasi tepi & item kosong dibuang)."""
    return [x.strip() for x in env(key).split(",") if x.strip()]


def env_opt(key: str, default: Optional[str] = None) -> Optional[str]:
    """Nilai OPSIONAL: key yang tidak ada -> ``default`` (script tetap jalan).
    Nilai kosong (``KEY=``) dikembalikan apa adanya sebagai string kosong."""
    return os.environ.get(key, default)


def env_opt_int(key: str, default: int) -> int:
    """Bilangan bulat opsional: key tidak ada / kosong -> ``default``."""
    raw = (env_opt(key) or "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        sys.exit(f"Konfigurasi '{key}'='{raw}' harus bilangan bulat")


def env_opt_bool(key: str, default: bool) -> bool:
    """Boolean opsional: key tidak ada / kosong -> ``default``."""
    raw = (env_opt(key) or "").strip()
    if not raw:
        return default
    return raw.lower() in ("1", "true", "yes")
