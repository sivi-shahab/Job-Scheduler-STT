#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Salin file .mp3 recording collection via SCP ke /data/recording/.

Folder sumber ada di server yang SAMA (NAS ter-mount lokal), jadi scp dipakai
dengan path lokal -> lokal (tanpa remote host / SSH key):
    {COLLECTION_BASE_DIR}/{folder_bulan}/{folder_tanggal}
    contoh: /data/collections/6. Juni 2026/8 Juni 2026

Script ini HANYA memindahkan (copy via scp) file — tidak ada konversi & tidak update DB.
File sumber tidak dihapus.
"""

import os
import sys
import uuid
import shlex
import socket
import time
import logging
from datetime import date, datetime
from pathlib import Path
from collections import Counter
import subprocess as sp

# ================== CONFIG (via ENV) ==================
SCP_RETRIES = int(os.getenv("SCP_RETRIES", "2"))  # total percobaan = SCP_RETRIES+1

COLLECTION_BASE_DIR = os.getenv("COLLECTION_BASE_DIR", "/data/collections")
# Placeholder format folder: {m}=bulan angka (6), {mm}=bulan 2 digit (06), {month}=nama bulan Indonesia (Juni),
# {d}=tanggal (8), {dd}=tanggal 2 digit (08), {Y}=tahun (2026)
MONTH_DIR_FMT = os.getenv("MONTH_DIR_FMT", "{m}. {month} {Y}")
DATE_DIR_FMT = os.getenv("DATE_DIR_FMT", "{d} {month} {Y}")
# Override tanggal target (YYYY-MM-DD) untuk backfill; kosong = hari ini
TARGET_DATE = os.getenv("TARGET_DATE", "").strip()
# Override path sumber lengkap (abaikan format bulan/tanggal di atas)
SOURCE_DIR_OVERRIDE = os.getenv("SOURCE_DIR", "").strip()
FILE_EXT = os.getenv("FILE_EXT", ".mp3").lower()

BASE_DATA = Path(os.getenv("BASE_DATA", "/data")).resolve()
OUT_DIR = Path(os.getenv("OUT_DIR", str(BASE_DATA / "recording"))).expanduser().resolve()
# Manifest nama file yang berhasil disalin per tanggal ({YYYY-MM-DD}.txt) — dibaca job5_collection.py
MANIFEST_DIR = Path(os.getenv("MANIFEST_DIR", str(BASE_DATA / "state" / "recording_collection"))).expanduser().resolve()

RUN_ID = os.getenv("RUN_ID") or uuid.uuid4().hex[:8]
HOST_ID = os.getenv("POD_NAME") or os.getenv("HOSTNAME") or socket.gethostname()
RUN_ENV = "kube" if os.getenv("KUBERNETES_SERVICE_HOST") else os.getenv("RUN_ENV", "vm")

LOG_DIR = Path(os.getenv("LOG_DIR", str(BASE_DATA / "logs" / "rec_collection_flow"))).expanduser().resolve()
LOG_TO_FILE = int(os.getenv("LOG_TO_FILE", "1"))
# ======================================================

BULAN_ID = [
    "Januari", "Februari", "Maret", "April", "Mei", "Juni",
    "Juli", "Agustus", "September", "Oktober", "November", "Desember",
]


def setup_logging() -> logging.Logger:
    logger = logging.getLogger("rec_collection_flow")
    logger.setLevel(logging.INFO)
    logger.propagate = False

    fmt = logging.Formatter(
        f"%(asctime)s [%(levelname)s] [run={RUN_ID}][env={RUN_ENV}][host={HOST_ID}] %(message)s"
    )

    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(sh)

    if LOG_TO_FILE:
        try:
            LOG_DIR.mkdir(parents=True, exist_ok=True)
            log_file = LOG_DIR / f"{time.strftime('%Y-%m-%d')}.log"
            fh = logging.FileHandler(log_file)
            fh.setFormatter(fmt)
            logger.addHandler(fh)
            logger._file_path = log_file
        except Exception as e:
            logger.warning("Gagal setup file logging ke %s (%s) — lanjut pakai stdout saja", LOG_DIR, e)

    return logger


log = setup_logging()


def end_run(status: str):
    log.info("=== END RUN run_id=%s env=%s host=%s status=%s ===", RUN_ID, RUN_ENV, HOST_ID, status)


# ------------------ Utils ------------------
def which(cmd: str) -> str | None:
    from shutil import which as _which
    return _which(cmd)


def run_cmd(cmd_list, check=True):
    log.debug("CMD: %s", " ".join(shlex.quote(str(c)) for c in cmd_list))
    return sp.run(cmd_list, check=check, stdout=sp.PIPE, stderr=sp.STDOUT, text=True)


def file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return -1


def target_date() -> date:
    if TARGET_DATE:
        return datetime.strptime(TARGET_DATE, "%Y-%m-%d").date()
    return date.today()


def build_source_dir(d: date) -> Path:
    if SOURCE_DIR_OVERRIDE:
        return Path(SOURCE_DIR_OVERRIDE)
    ph = {
        "m": d.month, "mm": f"{d.month:02d}", "month": BULAN_ID[d.month - 1],
        "d": d.day, "dd": f"{d.day:02d}", "Y": d.year,
    }
    return Path(COLLECTION_BASE_DIR) / MONTH_DIR_FMT.format(**ph) / DATE_DIR_FMT.format(**ph)


# ------------------ Listing --------------------
def list_source_files(src_dir: Path) -> list[tuple[Path, int]] | None:
    """Return list (path, size) file FILE_EXT di src_dir, atau None jika folder tidak bisa dibaca."""
    if not src_dir.is_dir():
        log.error("Folder sumber tidak ada / bukan folder: %s", src_dir)
        return None
    try:
        files = [(p, p.stat().st_size) for p in src_dir.iterdir()
                 if p.is_file() and p.name.lower().endswith(FILE_EXT)]
    except OSError as e:
        log.error("Gagal baca folder sumber %s: %s", src_dir, e)
        return None
    files.sort(key=lambda x: x[0].name)
    return files


# ------------------ SCP --------------------
def scp_file(src_path: Path, src_size: int, dst_path: Path) -> bool:
    """SCP (lokal -> lokal) ke .part lalu rename atomik ke dst_path, validasi size sama dengan sumber."""
    tmp_path = dst_path.parent / f".{dst_path.name}.part"
    name = dst_path.name

    for attempt in range(1, SCP_RETRIES + 2):
        try:
            # Kedua path absolut (diawali '/'), jadi scp tidak menganggap ':' di nama file sebagai host.
            cmd = ["scp", "-p", str(src_path.resolve()), str(tmp_path)]
            log.info("[file=%s] SCP attempt %d/%d: %s -> %s",
                     name, attempt, SCP_RETRIES + 1, src_path, dst_path)
            t0 = time.time()
            run_cmd(cmd, check=True)
            elapsed = time.time() - t0

            sz = file_size(tmp_path)
            if sz <= 0 or sz != src_size:
                log.error("[file=%s] SCP exit 0 TAPI size tidak cocok (tujuan=%d, sumber=%d)",
                          name, sz, src_size)
                tmp_path.unlink(missing_ok=True)
            else:
                tmp_path.replace(dst_path)
                log.info("[file=%s] SCP OK dalam %.2fs, size=%d bytes -> %s", name, elapsed, sz, dst_path)
                return True
        except sp.CalledProcessError as e:
            log.warning("[file=%s] SCP gagal (attempt %d/%d): %s\nOUTPUT:\n%s",
                        name, attempt, SCP_RETRIES + 1, e, e.stdout)
            tmp_path.unlink(missing_ok=True)
        time.sleep(1.2 * attempt)

    log.error("[file=%s] SCP gagal setelah %d percobaan, src=%s", name, SCP_RETRIES + 1, src_path)
    return False


def write_manifest(d: date, names: list[str]):
    """Append nama file ke manifest tanggal d (duplikat diabaikan)."""
    if not names:
        return
    try:
        MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
        manifest = MANIFEST_DIR / f"{d.isoformat()}.txt"
        existing = set(manifest.read_text().split("\n")) if manifest.exists() else set()
        new = [n for n in names if n not in existing]
        with open(manifest, "a") as f:
            for n in new:
                f.write(n + "\n")
        log.info("Manifest %s: +%d file (total %d)", manifest, len(new), len(existing - {""}) + len(new))
    except Exception as e:
        log.error("Gagal tulis manifest ke %s: %s", MANIFEST_DIR, e)


def process_file(src_path: Path, src_size: int, stats: Counter) -> bool:
    name = src_path.name
    dst_path = OUT_DIR / name

    if src_size <= 0:
        log.warning("[file=%s] File sumber 0 byte, skip: %s", name, src_path)
        stats["skipped_empty_source"] += 1
        return False

    dst_sz = file_size(dst_path)
    if dst_sz == src_size:
        log.info("[file=%s] SKIP, sudah ada di tujuan dengan size sama (%d bytes): %s", name, dst_sz, dst_path)
        stats["skipped_exists"] += 1
        return True
    if dst_sz >= 0:
        log.warning("[file=%s] File tujuan ada tapi size beda (tujuan=%d, sumber=%d) — salin ulang",
                    name, dst_sz, src_size)

    ok = scp_file(src_path, src_size, dst_path)
    stats["copied" if ok else "failed_scp"] += 1
    return ok


# ----------------- Main -------------------
def main():
    log_file = getattr(log, "_file_path", None)
    log.info("=== START RUN run_id=%s env=%s host=%s pid=%s log_file=%s ===",
             RUN_ID, RUN_ENV, HOST_ID, os.getpid(), log_file or "(disabled)")

    if not which("scp"):
        log.error("'scp' tidak ditemukan. Install: sudo apt-get install -y openssh-client")
        end_run("FAILED")
        sys.exit(2)

    try:
        d = target_date()
    except ValueError:
        log.error("TARGET_DATE tidak valid: %r (format YYYY-MM-DD)", TARGET_DATE)
        end_run("FAILED")
        sys.exit(2)

    src_dir = build_source_dir(d)
    # Data collection HANYA dari COLLECTION_BASE_DIR (/data/collections). File di
    # luar itu bukan collection -- jangan masuk manifest (Job 5 akan meng-upload-nya
    # ke App B dengan campaign Collection).
    if not src_dir.resolve().is_relative_to(Path(COLLECTION_BASE_DIR).resolve()):
        log.error("SOURCE_DIR %s di luar %s — bukan data collection, dibatalkan",
                  src_dir, COLLECTION_BASE_DIR)
        end_run("FAILED")
        sys.exit(2)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    log.info("Config: SOURCE_DIR=%r FILE_EXT=%s OUT_DIR=%s", str(src_dir), FILE_EXT, OUT_DIR)

    files = list_source_files(src_dir)
    if files is None:
        log.error("Tidak bisa membaca folder sumber (folder belum ada / NAS tidak ter-mount?)")
        end_run("FAILED")
        sys.exit(1)

    log.info("Total file %s ditemukan: %d", FILE_EXT, len(files))

    stats: Counter = Counter()
    ready: list[str] = []
    for src_path, src_size in files:
        try:
            if process_file(src_path, src_size, stats):
                ready.append(src_path.name)
        except Exception as e:
            log.exception("[file=%s] Exception tak tertangani: %s", src_path, e)
            stats["unhandled_exception"] += 1

    write_manifest(d, ready)

    log.info("=== RINGKASAN RUN ===")
    log.info("Total file     : %d", len(files))
    for k in sorted(stats):
        log.info("  %-28s: %d", k, stats[k])

    n_ok = stats.get("copied", 0) + stats.get("skipped_exists", 0)
    if len(files) > 0 and n_ok == 0:
        log.error("GAGAL TOTAL: 0 dari %d file berhasil disalin", len(files))
        end_run("FAILED")
        sys.exit(1)

    end_run("OK")


if __name__ == "__main__":
    main()
