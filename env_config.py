"""Pembaca konfigurasi bersama untuk scheduler_jobs.py (scheduler),
refresh_recording_tms_api.py (Job 1) dan process_recording.py (Job 2).

Semua parameter ada di .env, tidak ada default di kode. File ini harus berada
satu folder dengan script yang memakainya. Env yang sudah ada (mis. diwarisi
dari scheduler, atau dari container) tidak ditimpa oleh .env.

Sengaja tanpa python-dotenv supaya tidak butuh dependency tambahan di server
air-gapped.
"""
import os
import sys
from pathlib import Path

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
