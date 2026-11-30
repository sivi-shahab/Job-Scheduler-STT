"""Batch ETL: mengisi ``dashboard.recording_tms_api`` dari TMS prospect time frame + rekaman.

Job ini mengambil prospek berstatus Agree dalam rentang tanggal tertentu (default
diatur JOB1_START_DAYS_BACK / JOB1_END_DAYS_AHEAD di .env) dari ``tms_prospect_time_frame`` (replika ecentrix), menentukan
agent yang berhak atas Agree tersebut, lalu menjodohkannya dengan rekaman e-centrix.
Baris hasil dipakai downstream (speech-to-text) lewat ``status_data IS NULL``.

Aturan bisnis:
1. Agree terakhir per ticket_id + campaign_id dalam rentang tanggal.
2. Jika Agree dicatat oleh ``UPDATE BY MICROSITE``, agent_id diisi dengan agent
       terakhir (group_id = 'Agent Tele Test') yang menghubungi ticket + campaign
       yang sama sebelum waktu Agree, tanpa batas tanggal dan apa pun statusnya.
3. Recording diambil dari agent tersebut untuk nasabah yang sama, durasi > 60 detik,
       dalam N hari kalender ke belakang (JOB1_LOOKBACK_DAYS / ``--lookback-days``) dari
       **last_contact_time** s/d akhir hari last_contact_time. Semua recording yang
       memenuhi syarat dimasukkan (satu baris per recording).
4. ``mis_date`` / ``julian_mis_date`` diambil dari ``last_contact_time``
       (= waktu Agree untuk Agree biasa, = kontak agent terakhir untuk microsite).

Alur transformasi::

    base -> base_micro -> micro ─┐
                                  ├─> agree_only ─> joined -> INSERT
    rec (semi-join kunci, durasi > 60 dtk) ────────┘

Catatan performa (dirancang untuk DB TANPA index):
    - Tidak ada ``LATERAL`` sama sekali. ``LATERAL`` dieksekusi sekali per baris
      sisi kiri; tanpa index setiap eksekusi adalah sequential scan, sehingga
      biayanya N x scan. CTE ``micro`` menggantinya dengan ``DISTINCT ON`` di atas
      satu scan, hasilnya identik.
    - Tabel rekaman discan sekali di CTE ``rec``, disaring lewat semi-join kunci
      **berpasangan** ``(recording_customer_id, agent_id)``. Pasangan, bukan dua
      ``IN`` terpisah, agar kombinasi silang (nasabah A x agent B yang tidak ada
      di daftar Agree) terbuang sebelum hash join.
    - Tidak ada batas tanggal absolut pada ``rec``. Karena aturan 2 tanpa batas
      tanggal, ``last_contact_time`` bisa jauh di masa lalu, jadi batas absolut
      apa pun akan melebar mengikuti baris tertua dan tidak memangkas apa pun.
      Jendela per baris tetap diterapkan di CTE ``joined``.
    - Total kerja: 3 sequential scan tetap (base, micro, rec), tidak bergantung
      jumlah baris Agree. Ini batas bawah tanpa index.
    - ``AS MATERIALIZED`` memberi planner jumlah baris yang pasti di tiap tahap,
      bukan estimasi berantai yang sering melenceng.
    - ``SET LOCAL work_mem`` hanya berguna bila ``EXPLAIN (ANALYZE, BUFFERS)``
      menunjukkan ``Batches:`` > 1 atau ``Sort Method: external merge``.

Kalau masih lambat, ongkosnya ada di scan tabel dan bukan di bentuk query.
Dua jalan keluar: buat ``idx_rec_cust_agent_time`` (paling efektif), atau arahkan
``JOB1_TABLE_RECORDING`` ke tabel staging berisi rekaman ~20 hari terakhir yang
di-refresh sekali sehari.

Job bersifat idempotent berkat ``ON CONFLICT (tiket_id, file_path) DO NOTHING``,
sehingga aman dijalankan berulang kali (mis. tiap jam). Unique index
``ux_recording_tms_api_tiket_file`` WAJIB ada; tanpa itu query gagal.

Usage::

    cd app
    # rentang & lookback sesuai .env
    python refresh_recording_tms_api.py --source-api http://localhost:8888

    # backfill rentang tertentu (end-date eksklusif)
    python refresh_recording_tms_api.py --source-api http://localhost:8888 \\
        --start-date 2026-10-02 --end-date 2026-10-03 --lookback-days 7

Env:
    DATABASE_URL dan JOB1_* -- lihat .env. Dibaca lewat env_config.py (.env di
    folder yang sama dengan env_config.py).

Index::

    -- WAJIB; tanpa ini INSERT gagal
    CREATE UNIQUE INDEX IF NOT EXISTS ux_recording_tms_api_tiket_file
        ON dashboard.recording_tms_api (tiket_id, file_path);

    -- OPSIONAL, sangat disarankan; menurunkan durasi dari menit ke detik
    CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rec_cust_agent_time
        ON dashboard."MANAF_ecentrix_recording" (recording_customer_id, agent_id, created_time DESC);
    CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tf_ticket_campaign_time
        ON dashboard."manaf_tms_prospect_time_frame" (ticket_id, campaign_id, created_time DESC);
"""
from datetime import date, timedelta
import argparse
import logging
import sys
import time

from sqlalchemy import create_engine, text

from env_config import env, env_int, env_list


# Ditulis ke stdout; scheduler menangkapnya ke aps_jobs.log.
logging.basicConfig(
    stream=sys.stdout, level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [job1] %(message)s",
)
log = logging.getLogger("refresh_recording_tms_api")


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


# --- Table Names (di .env tanpa kutip; dikutip di sini karena bisa mixed-case) ---
TABLE_TIME_FRAME = f'"{env("JOB1_TABLE_TIME_FRAME")}"'
TABLE_RECORDING  = f'"{env("JOB1_TABLE_RECORDING")}"'
TABLE_CAMPAIGN   = f'"{env("JOB1_TABLE_CAMPAIGN")}"'

# --- Business rules ---
MICROSITE_AGENT          = env("JOB1_MICROSITE_AGENT")
AGENT_GROUP              = env("JOB1_AGENT_GROUP")
MIN_DURATION_SEC         = env_int("JOB1_MIN_DURATION_SEC")
DEFAULT_LOOKBACK_DAYS    = env_int("JOB1_LOOKBACK_DAYS")
EXCLUDED_CAMPAIGNS       = env_list("JOB1_EXCLUDED_CAMPAIGNS")

_excluded_sql = ", ".join(_sql_literal(c) for c in EXCLUDED_CAMPAIGNS)

# Sort/hash tetap di memori. Cek EXPLAIN dulu; kalau Batches: 1 dan Sort Method
# bukan "external merge", baris SET LOCAL di main() bisa dihapus.
WORK_MEM = "256MB"

STATEMENT_TIMEOUT = "15min"


INSERT_SQL = f"""
WITH base AS MATERIALIZED (                      -- 1x scan: Agree terakhir per ticket + campaign
    SELECT DISTINCT ON (a.ticket_id, a.campaign_id)
        a.ticket_id      AS id,
        a.prospect_id,
        a.customer_id,
        a.campaign_id    AS campaign_code,
        a.created_by     AS agent_id_raw,
        a.created_time   AS created_time_raw     -- waktu Agree
    FROM dashboard.{TABLE_TIME_FRAME} a
    WHERE a.created_time >= :start_date
      AND a.created_time <  :end_date
      AND a.response_status = 'Agree'
      AND a.campaign_id NOT IN ({_excluded_sql})
    ORDER BY a.ticket_id, a.campaign_id, a.created_time DESC, a.prospect_id DESC  -- tiebreak deterministik
),
base_micro AS MATERIALIZED (                     -- hanya baris microsite; mengecilkan sisi join micro
    SELECT id, campaign_code, created_time_raw
    FROM base
    WHERE agent_id_raw = {_sql_literal(MICROSITE_AGENT)}
),
micro AS MATERIALIZED (                          -- 1x scan: agent terakhir sebelum Agree, TANPA batas tanggal
    SELECT DISTINCT ON (x.ticket_id, x.campaign_id)
        x.ticket_id,
        x.campaign_id,
        x.created_by,
        x.created_time
    FROM dashboard.{TABLE_TIME_FRAME} x
    JOIN base_micro b
      ON b.id             = x.ticket_id
     AND b.campaign_code  = x.campaign_id
     AND x.created_time   < b.created_time_raw   -- harus sebelum waktu Agree
    WHERE x.group_id    = {_sql_literal(AGENT_GROUP)}
      AND x.created_by IS NOT NULL
      AND x.created_by <> {_sql_literal(MICROSITE_AGENT)}
    ORDER BY x.ticket_id, x.campaign_id, x.created_time DESC   -- yang paling dekat ke Agree
),
agree_only AS MATERIALIZED (                     -- microsite mewarisi agent; tanpa agent dibuang
    SELECT
        b.id,
        b.prospect_id,
        b.customer_id,
        b.campaign_code,
        b.agent_id_raw,
        b.created_time_raw,
        COALESCE(m.created_by,
                 NULLIF(b.agent_id_raw, {_sql_literal(MICROSITE_AGENT)}))  AS agent_id,
        COALESCE(m.created_time,
                 CASE WHEN b.agent_id_raw <> {_sql_literal(MICROSITE_AGENT)}
                      THEN b.created_time_raw END)                         AS last_contact_time
    FROM base b
    LEFT JOIN micro m
           ON m.ticket_id   = b.id
          AND m.campaign_id = b.campaign_code
    WHERE COALESCE(m.created_by,
                   NULLIF(b.agent_id_raw, {_sql_literal(MICROSITE_AGENT)})) IS NOT NULL
),
rec AS MATERIALIZED (                            -- 1x scan: semi-join kunci berpasangan
    SELECT
        rr.recording_customer_id,
        rr.agent_id,
        rr.created_time,
        rr.a_number,
        rr.file_path
    FROM dashboard.{TABLE_RECORDING} rr
    WHERE rr.duration > {MIN_DURATION_SEC}
      AND rr.file_path IS NOT NULL
      AND (rr.recording_customer_id, rr.agent_id) IN (
              SELECT prospect_id, agent_id FROM agree_only
          )
),
joined AS (                                      -- jendela per baris: (last_contact - N hari) s/d akhir hari last_contact
    SELECT
        TO_CHAR(a.last_contact_time, 'YYYYDDD')  AS julian_mis_date,
        TO_CHAR(a.last_contact_time, 'YYYYMMDD') AS mis_date,
        a.id,
        a.prospect_id,
        a.customer_id,
        NULL::text                               AS cust_name,
        c.name                                   AS campaign,
        a.agent_id,
        a.agent_id_raw                           AS created_by,
        rr.created_time                          AS recording_created_time,
        rr.a_number,
        a.campaign_code                          AS context,
        rr.file_path
    FROM agree_only a
    LEFT JOIN dashboard.{TABLE_CAMPAIGN} c
           ON c.code = a.campaign_code
    JOIN rec rr
           ON rr.recording_customer_id = a.prospect_id
          AND rr.agent_id              = a.agent_id
          AND rr.created_time >= a.last_contact_time::date - (:lookback_days * INTERVAL '1 day')
          AND rr.created_time <  a.last_contact_time::date + INTERVAL '1 day'
)
INSERT INTO dashboard.recording_tms_api (
  tiket_id, file_path,
  julian_mis_date, mis_date, id, prospect_id, customer_id, cust_name,
  campaign, agent_id, status, created_by, created_time, created_date,
  recording_customer_id, recording_created_time, a_number, context,
  source_api, load_date, status_data, error_message
)
SELECT
  j.id || '_' || TO_CHAR(j.recording_created_time, 'YYYYMMDDHH24MISS') AS tiket_id,
  j.file_path,
  j.julian_mis_date, j.mis_date, j.id, j.prospect_id, j.customer_id, j.cust_name,
  j.campaign, j.agent_id,
  NULL                                AS status,
  j.created_by,
  j.recording_created_time::timestamp AS created_time,
  j.recording_created_time::date      AS created_date,
  j.prospect_id                       AS recording_customer_id,
  j.recording_created_time, j.a_number, j.context,
  :source_api, CURRENT_DATE, NULL, NULL
FROM joined j
ON CONFLICT (tiket_id, file_path) DO NOTHING;
"""


def main(source_api: str, start_date: date, end_date: date, lookback_days: int) -> None:
    """Menjalankan satu siklus ETL dalam satu transaksi (commit/rollback otomatis)."""
    if end_date <= start_date:
        raise ValueError(f"end_date ({end_date}) harus lebih besar dari start_date ({start_date})")
    if lookback_days < 0:
        raise ValueError(f"lookback_days ({lookback_days}) tidak boleh negatif")

    log.info("START: source_api=%s start_date=%s end_date=%s (eksklusif) lookback_days=%d",
             source_api, start_date, end_date, lookback_days)
    log.info("Tabel: time_frame=%s recording=%s campaign=%s",
             TABLE_TIME_FRAME, TABLE_RECORDING, TABLE_CAMPAIGN)
    log.info("Aturan: durasi > %d dtk, grup agent=%s, campaign dikecualikan=%s",
             MIN_DURATION_SEC, AGENT_GROUP, ", ".join(EXCLUDED_CAMPAIGNS))

    t_start = time.monotonic()
    log.info("Membuat engine database")
    engine = create_engine(env("DATABASE_URL"), pool_pre_ping=True, future=True)

    try:
        log.info("Membuka koneksi & transaksi")
        with engine.begin() as conn:
            log.info("Koneksi OK, set work_mem=%s, enable_nestloop=off, jit=off, statement_timeout=%s",
                     WORK_MEM, STATEMENT_TIMEOUT)
            conn.execute(text(f"SET LOCAL work_mem = '{WORK_MEM}'"))
            # Tabel time_frame cepat bloat -> statistik basi -> planner menebak base_micro = 1 baris
            # lalu memilih Nested Loop yang memindai tabel time_frame sekali per baris microsite
            # (terbukti di EXPLAIN 2026-11-30). Semua join di query ini paling cepat dengan Hash/Merge Join.
            conn.execute(text("SET LOCAL enable_nestloop = off"))
            # Overhead compile JIT (Inlining + Optimization) tidak sebanding untuk query ini.
            conn.execute(text("SET LOCAL jit = off"))
            conn.execute(text(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"))

            log.info("Menjalankan INSERT ETL")



            # log.info("Koneksi OK, set work_mem=%s", WORK_MEM)
            # conn.execute(text(f"SET LOCAL work_mem = '{WORK_MEM}'"))

            # log.info("Menjalankan INSERT ETL")
            t_query = time.monotonic()
            result = conn.execute(text(INSERT_SQL), {
                "start_date":    start_date,
                "end_date":      end_date,
                "lookback_days": lookback_days,
                "source_api":    source_api,
            })
            inserted = result.rowcount
            log.info("Query selesai: %d baris di-insert, durasi=%.1fs",
                     inserted, time.monotonic() - t_query)
        log.info("Transaksi di-commit")
    finally:
        engine.dispose()
        log.info("Koneksi database ditutup")

    log.info(
        "SELESAI: Agree %s s/d %s, lookback %d hari, inserted %d row(s) (ON CONFLICT DO NOTHING), "
        "total durasi=%.1fs",
        start_date, end_date - timedelta(days=1), lookback_days, inserted, time.monotonic() - t_start,
    )


def _error_message(e: Exception) -> str:
    """Pesan error ringkas: pakai error asli DB (tanpa dump SQL) bila ada."""
    orig = getattr(e, "orig", None)
    if orig is not None:
        return f"{type(orig).__name__}: {str(orig).strip()}"
    return f"{type(e).__name__}: {e}"


if __name__ == "__main__":
    today = date.today()

    ap = argparse.ArgumentParser()
    ap.add_argument("--source-api", required=True,
                    help="Tag sumber untuk kolom source_api (mis. http://localhost:8888 atau nama job)")
    ap.add_argument("--start-date", type=date.fromisoformat, default=today - timedelta(days=env_int("JOB1_START_DAYS_BACK")),
                    help="Tanggal awal Agree, inklusif (YYYY-MM-DD). Default: hari ini - JOB1_START_DAYS_BACK")
    ap.add_argument("--end-date", type=date.fromisoformat, default=today + timedelta(days=env_int("JOB1_END_DAYS_AHEAD")),
                    help="Tanggal akhir Agree, eksklusif (YYYY-MM-DD). Default: hari ini + JOB1_END_DAYS_AHEAD")
    ap.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS,
                    help=f"Jumlah hari ke belakang dari tanggal Agree untuk recording. Default: {DEFAULT_LOOKBACK_DAYS}")
    args = ap.parse_args()

    try:
        main(source_api=args.source_api, start_date=args.start_date,
             end_date=args.end_date, lookback_days=args.lookback_days)
    except Exception as e:
        log.error("Failed to run job: %s", _error_message(e))
        sys.exit(1)  # wajib non-nol agar cron tidak menganggap sukses