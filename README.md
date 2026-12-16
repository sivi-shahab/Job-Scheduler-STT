# app_scheduler — `scheduler_jobs.py`

Daemon APScheduler (`BlockingScheduler`, timezone `Asia/Jakarta`) yang menjalankan
tiga job harian untuk pipeline recording TMS → transcript → evaluasi.

Dijalankan sebagai systemd service `app-scheduler.service` dengan interpreter
`/data/app_scheduler/.venv/bin/python`.

---

## 1. Ringkasan job

| Job | Jadwal (WIB) | Job ID | Jenis | Fungsi |
|-----|--------------|--------|-------|--------|
| Job-1 | 21:30 | `job1_daily_2130` | subprocess (conda) | Isi tabel `recording_tms_api` dari source API `:8888` |
| Job-2 | 21:35 | `job2_daily_2135` | subprocess (conda) | Proses recordings, set `processed_at` |
| Job-3 | 05:00 | `job3_daily_0500_cashline` | HTTP | Warm cache → download PDF → upload transcript |

**Ketergantungan:** Job-2 hanya berjalan bila Job-1 sukses **di hari kalender yang
sama**. Job-3 berdiri sendiri — tidak memeriksa status Job-1/Job-2.

Konfigurasi trigger untuk ketiga job:

- `coalesce=True` — kalau ada beberapa jadwal tertunggak, hanya dijalankan sekali.
- `misfire_grace_time=900` (15 menit) — job yang telat > 15 menit dilewati.
- `max_instances=1` — tidak boleh ada dua instance job yang sama berjalan bersamaan.
- `replace_existing=True`.

---

## 2. Setup

### 2.1 Prasyarat

- **Python 3.9+** untuk `zoneinfo` (venv saat ini memakai **3.13.5**). Di bawah
  3.9 perlu `pytz` — lihat baris yang di-comment di `requirements.txt`.
- **Miniconda** di `/home/sys-adm/miniconda3` beserta dua environment terpisah
  yang dipakai Job-1 dan Job-2 (lihat bagian 8). `.venv` di sini **tidak**
  dipakai oleh kedua job tersebut.
- Akses jaringan ke service pendukung: `:8888` (source API Job-1), `:8002`
  (App A), `:8010` (download service), `:4000` (App B).

### 2.2 Virtualenv & dependensi

```bash
cd /data/app_scheduler
python3 -m venv .venv                                  # lewati kalau .venv sudah ada
./.venv/bin/python -m pip install --upgrade pip
./.venv/bin/python -m pip install -r requirements.txt
```

Verifikasi cepat:

```bash
./.venv/bin/python - <<'PY'
import apscheduler, requests
from zoneinfo import ZoneInfo
print(apscheduler.__version__, requests.__version__, ZoneInfo("Asia/Jakarta"))
PY
```

### 2.3 Konfigurasi `.env`

```bash
cp .env.example .env
chmod 600 .env
```

Isi tiga nilai bertanda `<isi-...>`: `DOWNLOAD_API_KEY`, `APPB_USERNAME`,
`APPB_PASSWORD`. Sisanya boleh dibiarkan sesuai default. Daftar lengkap variabel
ada di bagian 4; cara memuatnya (systemd `EnvironmentFile` atau `set -a`) di
bagian 5.

### 2.4 Direktori kerja

`/home/sys-adm/logs` dan `PDF_WORK_DIR` dibuat otomatis oleh kode
(`mkdir(parents=True, exist_ok=True)`) — tidak perlu dibuat manual, tapi user
yang menjalankan service harus punya izin tulis ke sana. Unit systemd saat ini
berjalan sebagai `root`, jadi aman.

### 2.5 Service systemd

Unit `/etc/systemd/system/app-scheduler.service` sudah ada. Tambahkan
`EnvironmentFile` supaya kredensial hanya berada di `.env` (detail dan
peringatan duplikasi kredensial ada di bagian 5):

```bash
sudo systemctl daemon-reload
sudo systemctl enable app-scheduler     # unit saat ini masih "disabled"
sudo systemctl start app-scheduler
sudo systemctl status app-scheduler
```

### 2.6 Smoke test

Jalankan Job-3 sekali secara manual tanpa menunggu jadwal 05:00:

```bash
cd /data/app_scheduler
set -a; . ./.env; set +a
./.venv/bin/python -c "import scheduler_jobs as s; print(s.job3())"
```

Cetakan `True` berarti semua grup berhasil diproses. Pantau detailnya di
`/home/sys-adm/logs/aps_jobs.log`.

---

## 3. Alur eksekusi

### `main()`

1. `_acquire_lock()` — buat `/tmp/aps_jobs.lock` berisi PID. Kalau lock sudah ada
   dan **umurnya < 24 jam**, proses langsung `sys.exit(1)` (anggap ada instance
   lain). Lock berumur ≥ 24 jam dianggap basi lalu dihapus.
2. Pasang handler `SIGINT`/`SIGTERM` → `_release_lock()` lalu `sys.exit(0)`.
3. Daftarkan tiga job, lalu `sched.start()` (blocking).
4. `finally: _release_lock()`.

### Job-1 — `job1()`

Menjalankan lewat `bash -lc`:

```
cd /data/api_insert_table/app && \
/home/sys-adm/miniconda3/bin/conda run -p /data/api_insert_table \
  --no-capture-output python refresh_recording_tms_api.py \
  --source-api http://localhost:8888
```

- Retry: `RETRIES=2` (total maksimum 3 percobaan), jeda `RETRY_DELAY_SEC=30` detik.
- Sukses (`rc == 0`) → tulis tanggal hari ini ke `/home/sys-adm/.job1_success_date`.
- Return `True`/`False`.

### Job-2 — `job2()`

```
cd /home/sys-adm && \
/home/sys-adm/miniconda3/bin/conda run -n process_recordings \
  --no-capture-output python /home/sys-adm/process_recordings.py
```

- **Gate:** `_is_job1_succeeded_today()` — isi `.job1_success_date` harus sama
  persis dengan tanggal hari ini (`%Y-%m-%d`). Kalau tidak, job di-skip dengan
  log `SKIP JOB-2` dan return `False`.
- Retry sama dengan Job-1 (2 retry, jeda 30 detik).

### Job-3 — `job3()`

Job HTTP murni, tidak memanggil subprocess. Urutannya:

1. **Ambil daftar per tanggal** — `GET {RECORDING_API_URL}?load_date=YYYY-MM-DD`
   untuk H-1 s/d H-`JOB3_LOOKBACK_DAYS` (bawaan 3; plus H-0 lebih dulu bila
   `JOB3_INCLUDE_TODAY=true`), tanggal dihitung di `SCHEDULER_TIMEZONE`.
   Response diharapkan JSON dengan field `items`, `load_date`, `context`, `count`.
   Tanggal yang gagal diambil hanya di-log; tanggal lain tetap diproses (return
   `False`). Grup dari semua tanggal digabung per `id` (item dedup per
   `tiket_id`); id yang sudah lengkap di App B dilewati oleh cek duplikat.
2. **Filter** — item dibuang bila `context` (lowercase, di-trim) ≠ `"cashline"`
   atau `tiket_id` kosong. Jumlah yang dibuang dihitung sebagai `skip_item`.
3. **Grouping** — `_group_items_by_id()` mengelompokkan item berdasarkan field
   `id`. Urutan grup mengikuti kemunculan pertama (insertion order dict Python
   3.7+). Item tanpa `id` tidak dibuang, melainkan masuk grup sendiri dengan
   key sintetis `_no_id_{tiket_id}` (grup berisi 1 item).
4. **Warming cache (paralel)** — untuk setiap group key yang **bukan**
   `_no_id_*`, panggil `GET {CASHLINE_NTB_API_BASE}/{id}` lewat
   `ThreadPoolExecutor(max_workers=4)`. Tujuannya mengisi cache
   Postgres/Redis/MinIO di App A supaya evaluasi LLM (Celery
   `process_transcript`) nanti dapat cache-hit, bukan fallback lambat ke DWH.
   Sepenuhnya **best-effort**: `_warm_cashline_cache()` menelan semua exception
   sendiri, HTTP 404 dianggap wajar (id memang tidak ada di DWH). Tidak pernah
   menghentikan job.
5. **Per grup, berurutan:**
   - Download tiap `tiket_id`: `GET {DOWNLOAD_BASE_URL}/{tiket_id}` dengan header
     `X-API-Key`, mode `stream=True`, ditulis chunk 8 KB ke
     `{PDF_WORK_DIR}/{tiket_id}.pdf`. File berukuran 0 byte dianggap error.
     Kegagalan satu file hanya di-log; file lain di grup itu tetap lanjut.
   - Kalau **tidak ada satu pun** file berhasil → grup dihitung `fail_groups`, lanjut ke grup berikutnya.
   - Kalau ada minimal 1 file → `_upload_transcript_multi()` mengirim **semua
     file grup itu dalam SATU request** `POST {UPLOAD_API_URL}` (multipart, field
     `files` diulang, plus form `campaign` dan `reuse=true`).
     Ini yang membuat backend menghitung `num_calls = jumlah file` sehingga satu
     `id` dengan 3 file menjadi **1 Result dengan `num_calls=3`**, bukan 3 Result
     terpisah. Kalau sebagian file gagal di-download, upload tetap jalan dengan
     file yang ada dan dicatat sebagai `upload SEBAGIAN`.
6. Return `True` bila `fail_groups == 0` dan semua tanggal berhasil diambil.
7. **Laporan ke App B (best-effort)** — `POST {INTAKE_REPORT_URL}` (JSON, Bearer
   yang sama dengan upload, retry sekali bila 401): slot, waktu, `load_dates`,
   ringkasan grup, grup bermasalah (`download_gagal` / `upload_sebagian` /
   `upload_gagal`) dan slot terlewat. Gagal lapor hanya WARNING.

**Slot terlewat:** di mode daemon, slot (job apa pun) sesudah daemon start yang
lewat `MISFIRE_GRACE_MIN` tanpa pernah dijalankan dicatat sekali sebagai WARNING
`JOB-3: slot 2026-12-16 12:30 terlewat (lewat grace 15 menit)` dan disimpan di
memori sampai terkirim di laporan JOB-3 berikutnya.

**Autentikasi App B:** `_appb_login()` melakukan `POST {APPB_LOGIN_URL}` dengan
body JSON; jika responsnya ≥ 400 diulang dengan body form-urlencoded
(kompatibel `OAuth2PasswordRequestForm` FastAPI). Token diambil dari
`access_token` / `token` / `jwt` dan **di-cache di variabel global** selama
proses hidup. Saat upload membalas `401`, `_upload_transcript_multi()` memanggil
`_appb_login(force=True)` sekali lalu mengulang request (maksimum 2 percobaan).

---

## 4. Variabel lingkungan

Semua dibaca lewat `os.getenv()` **saat import modul** — perubahan nilai
memerlukan restart service.

| Variabel | Default di kode | Keterangan |
|----------|-----------------|------------|
| `RECORDING_API_URL` | `http://localhost:8002/recording/tms-cashline` | Sumber daftar recording cashline (App A) |
| `CASHLINE_NTB_API_BASE` | `http://localhost:8002/campaign/cashline-ntb` | Base URL warming cache, dipanggil `/{id}` |
| `DOWNLOAD_BASE_URL` | `http://localhost:8010/api/downloads` | Endpoint **streaming** PDF (plural) |
| `DOWNLOAD_API_KEY` | *(hardcoded di source)* | Header `X-API-Key` ke `:8010` |
| `UPLOAD_API_URL` | `http://localhost:4000/upload_transcript` | Upload multipart ke App B |
| `UPLOAD_CAMPAIGN` | `Cashline` | Field form `campaign` |
| `APPB_LOGIN_URL` | `http://localhost:4000/auth/login` | Login App B → JWT |
| `APPB_USERNAME` | *(kosong)* | Wajib, kalau kosong semua upload 401 |
| `APPB_PASSWORD` | *(kosong)* | Wajib |
| `PDF_WORK_DIR` | `/home/sys-adm/tms_pdf` | Folder simpan PDF, dibuat otomatis |
| `HTTP_TIMEOUT` | `60` | Timeout detik untuk semua request Job-3 |
| `JOB3_LOOKBACK_DAYS` | `3` (opsional) | Job-3 mengambil load_date H-1 s/d H-N; `1` = perilaku lama (hanya H-1). Samakan dengan worker App B |
| `JOB3_INCLUDE_TODAY` | `false` (opsional) | `true` = ikut ambil H-0 sebelum H-1 |
| `INTAKE_REPORT_URL` | path `UPLOAD_API_URL` diganti `/pipeline/intake_report` (opsional) | Laporan run Job-3 ke App B; di-set kosong = nonaktif |

Konstanta yang **tidak** bisa diatur lewat env (harus edit kode):
`LOG_DIR`, `STATE_FILE`, `LOCK_FILE`, `JOB1_CMD`, `JOB2_CMD`, `RETRIES`,
`RETRY_DELAY_SEC`, `MISFIRE_GRACE`, `COALESCE`, `WARM_MAX_WORKERS`, dan jadwal cron.

---

## 5. Cara pakai `.env`

`scheduler_jobs.py` **tidak** memanggil `load_dotenv()` dan `python-dotenv`
tidak terpasang di `.venv`. Jadi file `.env` tidak dibaca otomatis. Dua cara
memakainya:

### Opsi A — lewat systemd (disarankan, tanpa ubah kode)

Tambahkan satu baris di `/etc/systemd/system/app-scheduler.service`, dan hapus
baris `Environment="APPB_USERNAME=..."` / `Environment="APPB_PASSWORD=..."`
supaya kredensial hanya tinggal di satu tempat:

```ini
[Service]
WorkingDirectory=/data/app_scheduler
EnvironmentFile=/data/app_scheduler/.env
ExecStart=/data/app_scheduler/.venv/bin/python scheduler_jobs.py
```

Lalu:

```bash
sudo systemctl daemon-reload
sudo systemctl restart app-scheduler
```

Catatan format `EnvironmentFile`: `KEY=VALUE` polos, tanpa `export`, tanpa
ekspansi shell (`$VAR` tidak diproses), tanpa spasi di sekitar `=`.

### Opsi B — untuk run manual dari shell

```bash
cd /data/app_scheduler
set -a; . ./.env; set +a
./.venv/bin/python scheduler_jobs.py
```

---

## 6. File & path yang dipakai

| Path | Isi |
|------|-----|
| `/home/sys-adm/logs/aps_jobs.log` | Log aplikasi, `RotatingFileHandler` 5 MB × 5 backup |
| `/data/app-scheduler.log` | stdout/stderr proses (diarahkan systemd) |
| `/home/sys-adm/.job1_success_date` | Penanda tanggal sukses Job-1 (`YYYY-MM-DD`) |
| `/tmp/aps_jobs.lock` | Lock anti double-run, berisi PID |
| `/home/sys-adm/tms_pdf/` | PDF hasil download Job-3 |

Log ditulis ke file **dan** stdout sekaligus (dua handler), format
`%(asctime)s [%(levelname)s] %(message)s`.

---

## 7. Operasional

```bash
# status & kontrol
sudo systemctl status app-scheduler
sudo systemctl restart app-scheduler
sudo systemctl enable app-scheduler        # unit saat ini masih "disabled"

# pantau log
tail -f /home/sys-adm/logs/aps_jobs.log
tail -f /data/app-scheduler.log

# cek penanda Job-1
cat /home/sys-adm/.job1_success_date
```

**Menjalankan satu job manual (tanpa menunggu jadwal):** buka Python REPL di
venv dengan env sudah ter-load:

```bash
cd /data/app_scheduler
set -a; . ./.env; set +a
./.venv/bin/python -c "import scheduler_jobs as s; s.job3()"
```

Atau aktifkan blok test yang sudah disiapkan di `main()`:

```python
from datetime import timedelta
sched.add_job(job3, next_run_time=datetime.now(TZ) + timedelta(seconds=5))
```

**Kalau service mati tidak wajar dan lock tertinggal:** proses baru akan menolak
start selama < 24 jam. Hapus manual setelah memastikan tidak ada proses lain:

```bash
cat /tmp/aps_jobs.lock          # cek PID
ps -p "$(cat /tmp/aps_jobs.lock)"
rm -f /tmp/aps_jobs.lock
```

---

## 8. Dependensi

`.venv` berisi: `APScheduler 3.11.0`, `requests 2.34.2`, `tzdata`, `tzlocal`,
`urllib3`, `certifi`, `charset_normalizer`, `idna`.

Timezone memakai `zoneinfo` (stdlib Python 3.9+); ada fallback ke `pytz` yang
**tidak terpasang** — fallback ini akan gagal kalau `zoneinfo` tidak tersedia,
tapi di Python 3.13 yang dipakai venv ini jalur `zoneinfo` selalu berhasil.

Job-1 dan Job-2 memakai environment **conda terpisah**, bukan `.venv` ini:

- Job-1: `conda run -p /data/api_insert_table`
- Job-2: `conda run -n process_recordings`

---

## 9. Catatan & hal yang perlu diperhatikan

1. **`DOWNLOAD_API_KEY` ter-hardcode sebagai default di source** (`scheduler_jobs.py:75`). Sebaiknya default dikosongkan dan nilainya hanya ada di `.env`.
2. **Kredensial App B** saat ini duplikat: ada di systemd unit *dan* di `.env`. Pilih satu sumber.
3. **Housekeeping PDF** — `PDF_WORK_DIR` tidak pernah dibersihkan. File `{tiket_id}.pdf` menumpuk; nama sama akan ditimpa. Pertimbangkan cron pembersih atau `tmpfiles.d`.
4. **Job-3 tanpa retry** — Job-1 dan Job-2 punya 2 retry, Job-3 tidak. Kegagalan jaringan sesaat saat 05:00 berarti satu grup hilang sampai jadwal besok.
5. **Return value job tidak dipakai** — APScheduler mengabaikan nilai balik; keberhasilan hanya terlihat dari log. Tidak ada alerting.
6. **Lock berbasis keberadaan file**, bukan `flock`. Ada celah race kecil saat dua proses start bersamaan, dan lock tidak otomatis hilang saat proses di-`SIGKILL`.
7. **Cache token JWT global** hanya di-refresh saat menemui HTTP 401. Untuk proses daemon yang hidup berhari-hari ini sudah cukup karena login dilakukan lagi di tiap run Job-3 bila token ditolak.
8. **Service masih `disabled`** — tidak otomatis start setelah reboot. Jalankan `systemctl enable app-scheduler` bila memang diinginkan.
