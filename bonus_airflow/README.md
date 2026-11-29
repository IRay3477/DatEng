# Bonus: Airflow + Dashboard Monitoring — Kelompok 5

Bonus di luar kewajiban Final Project (Airflow dan dashboard tidak wajib). Folder ini disertakan di repository dan folder pengumpulan Google Drive (`project/bonus_airflow/`), dan dibahas di laporan Bab 3.6. Pipeline yang sama dengan notebook final (Crossref + DOAJ + kurs → Parquet + SQLite) dijalankan oleh **Apache Airflow 3.3.2** di Docker. Setiap run menghasilkan **dashboard.html** statis.

## Isi folder

```
bonus_airflow/
├─ docker-compose.yaml      Airflow 3.3.2 (LocalExecutor) + PostgreSQL
├─ Dockerfile               image resmi Airflow + package pipeline
├─ requirements-k5.txt      pandas/numpy/pyarrow (versi sama dengan Colab) + plotly
├─ .env.example             contoh .env (CROSSREF_EMAIL); salin jadi .env, jangan dikumpulkan
├─ dags/
│  ├─ k5_publication_pipeline.py   DAG Airflow
│  ├─ .airflowignore               folder k5_pipeline/ bukan DAG
│  └─ k5_pipeline/
│     ├─ core.py            kode pipeline, DIEKSPOR dari notebook final (jangan diedit manual)
│     ├─ dag_spec.py        salinan PIPELINE_DAG untuk file DAG (dicek sama dengan core.py)
│     ├─ airflow_runner.py  penghubung task Airflow ↔ fungsi task notebook
│     └─ dashboard.py       pembuat dashboard.html dari logs/
├─ tools/
│  ├─ export_from_notebook.py   ekspor ulang core.py dari notebook final
│  └─ make_failure_fixture.py   buat/hapus snapshot fixture untuk demo failure run
├─ k5_data/                 data pipeline lokal (K5_BASE_DIR), terpisah dari Google Drive. TIDAK ikut repo, tetapi ikut di Drive pengumpulan (lihat bawah)
│  ├─ raw/                  salinan raw/ dari Drive (snapshot 2026-10-30, 2026-11-07, 2026-11-26)
│  ├─ processed/, processed_backfill/, staging/, logs/, work/   dibuat oleh pipeline
│  └─ dashboard/dashboard.html
└─ logs/, config/, plugins/ dipakai Airflow
```

## Hubungan dengan notebook final

- `core.py` dibuat oleh `tools/export_from_notebook.py` dari 21 sel library notebook final, **tanpa mengubah logika**. Yang diambil cuma definisi (import, fungsi, class, konstanta). Print dan kode walkthrough di level atas dibuang. Hanya ada tiga penggantian khas Colab:
  1. Mount Google Drive diganti `BASE_DIR` dari environment variable `K5_BASE_DIR` (`/opt/airflow/k5_data`).
  2. `LOCAL_WORK_DIR = Path("work")` diganti `BASE_DIR / "work"`, supaya semua proses task Airflow memakai folder kerja yang sama.
  3. `display()` Jupyter diganti fungsi yang mencetak tabel ke log task.
- Notebook final, repo, dan paket pengumpulan **tidak diubah**. Kalau notebook berubah, jalankan ulang ekspor:
  `python tools/export_from_notebook.py <notebook final>.ipynb dags/k5_pipeline/core.py`.
- Satu task Airflow menjalankan satu fungsi `TASK_FUNCTIONS[...]` yang sama dengan notebook. Status task tetap dicatat dengan `TaskTracker` notebook, jadi isi `logs/` (task_runs, task_events, pipeline_run_history, monitoring_summary, alerts, quality_reports, run_metadata) formatnya sama.

## DAG

```
prepare_run → extract_crossref ┐
            → extract_doaj     ├→ write_manifest → raw_validation → clean_crossref ┐
            → extract_fx       ┘                                  → clean_doaj     ┴→ integration
            → load → processed_validation → publish
semua task di atas → finalize_run → build_dashboard → check_run_status
```

- **11 task tengah = `PIPELINE_DAG` notebook**, dependency-nya sama persis. Dengan LocalExecutor, task dalam satu level berjalan paralel. Di notebook, task dalam satu level masih dijalankan berurutan.
- `prepare_run` adalah bagian pembuka `run_pipeline()`: run_id, run_type, `recover_processed()`, penolakan backfill tanpa raw, dan aturan 1 snapshot = 1 hari.
- `finalize_run` adalah bagian penutup `run_pipeline()`. Trigger rule-nya `all_done`, jadi tetap jalan saat ada task gagal. Task yang tidak jalan dicatat `skipped`.
- `build_dashboard` menulis ulang `k5_data/dashboard/dashboard.html`.
- `check_run_status` adalah task terakhir. Task ini gagal jika pipeline gagal, supaya status DAG run di Airflow sama dengan status pipeline.
- Antar task, `ctx` (berisi DataFrame) disimpan sebagai pickle di `k5_data/work/_airflow/<run Airflow>/`. Folder ini dihapus oleh `finalize_run`.
- Retry: `retries=0` di level task. Retry hanya ada di request HTTP di dalam task extract (3×, backoff 2 dan 4 detik, hanya transient), sama seperti notebook.
- `max_active_runs=1`: tidak ada dua run yang menulis `processed/` bersamaan. Ini menutup limitation concurrent run, tapi hanya di Airflow.

### Schedule

`0 9 1 * *` Asia/Makassar, sama dengan `PIPELINE_SCHEDULE` notebook. Saat dibuat, DAG berstatus **paused**. Setelah di-unpause, run terjadwal pertama adalah tanggal 1 berikutnya pukul 09:00 WITA. Slot jadwal yang sudah lewat tidak dijalankan (`run_immediately=False`, `catchup=False`). Schedule hanya jalan selama laptop menyala dan Docker berjalan.

### Trigger manual (tombol Trigger di UI)

| Param `snapshot_date` | Yang terjadi |
|---|---|
| kosong | snapshot hari ini (WITA): ambil data baru dari ketiga API (butuh `CROSSREF_EMAIL` di `.env`; di laptop uji 23 menit, di Colab ±10 menit) |
| `2026-11-26` | rerun snapshot yang raw-nya sudah lengkap (normal untuk run pertama, rerun setelahnya) |
| `2026-10-30` | backfill → hasil ke `processed_backfill/snapshot_date=2026-10-30/` |
| tanggal lain tanpa raw | ditolak di `prepare_run` (`SnapshotDateError`) |

## Yang tidak ikut repo

`.env` (berisi email) tidak disertakan di repo maupun Drive pengumpulan. `k5_data/` (raw, processed, logs, dashboard; ratusan MB) dan `logs/` Airflow tidak masuk repo (lihat `.gitignore`), tetapi disertakan di Drive pengumpulan (`project/bonus_airflow/`) sebagai bukti hasil uji di laptop. Untuk menjalankan ulang:

1. Buat folder `k5_data\raw\` lalu salin isi folder `raw/` dari Google Drive pipeline ke sana (minimal `crossref/`, `doaj/`, `fx_rates/` dan `_manifests/` untuk snapshot yang mau diproses). Tanpa raw, hanya snapshot hari ini yang bisa diambil (butuh `CROSSREF_EMAIL`).
2. Folder `processed/`, `logs/`, `dashboard/`, dan lainnya dibuat otomatis oleh pipeline.

## Cara menjalankan (Windows + Docker Desktop)

Kebutuhan: Docker Desktop dengan backend WSL 2, RAM minimal 4 GB untuk Docker, ruang disk ±10 GB.

1. Buka terminal di folder `bonus_airflow`.
2. Salin `.env.example` menjadi `.env`, lalu isi `CROSSREF_EMAIL=` dengan email polite pool. Ini cuma perlu untuk mengambil snapshot baru.
3. Bangun image lalu jalankan:
   ```
   docker compose build
   docker compose up -d
   ```
   Saat pertama kali, tunggu sampai `docker compose ps` menampilkan `healthy` untuk apiserver, scheduler, dan dag-processor.
4. Buka http://localhost:8080 lalu login dengan user `airflow` dan password `airflow`. Ini akun lokal bawaan compose resmi.
5. Buka DAG `k5_publication_pipeline`, aktifkan toggle (unpause), lalu klik **Trigger** dan isi `snapshot_date`.
6. Dashboard ada di `k5_data\dashboard\dashboard.html`. Buka dengan double-click di browser.
7. Untuk berhenti: `docker compose down`. Data di `k5_data/` tetap ada. Menambahkan `-v` juga menghapus database riwayat Airflow.

Kalau isi `dags/` diganti saat container masih jalan, **timpa file-nya, jangan hapus lalu buat ulang folder `dags/`**. Kalau folder dihapus, container tetap melihat folder lama yang sudah kosong, task gagal start ("Dag not found"), dan statusnya macet di `up_for_reschedule`. Solusinya `docker compose up -d --force-recreate`.

### Demo failure run

```
docker compose exec airflow-scheduler python /opt/airflow/tools/make_failure_fixture.py /opt/airflow/k5_data 2026-11-26 2026-11-27
```
Lalu trigger dengan `snapshot_date = 2026-11-27`. Hasil yang diharapkan:
- `raw_validation` gagal karena kolom DOAJ `Journal license` dihapus di fixture.
- Task turunannya berstatus `upstream_failed`.
- `processed/` tidak berubah.
- Alert ERROR tercatat dan DAG run berstatus failed.

**Setelah demo, wajib hapus fixture-nya** (perintah yang sama ditambah `--remove`). Selama fixture masih ada, snapshot 2026-11-26 dianggap backfill.

## Hasil uji (laptop kelompok: Windows + Docker Desktop, 2026-11-28 WITA)

| Uji | Hasil |
|---|---|
| Unpause DAG | tidak ada run otomatis; next run 2026-12-01 09:00 WITA |
| Normal run 2026-11-26 | success, 64,6 detik; 20.000 artikel, 3.827 match (19,13%), gate PASS + 2 WARNING; `articles_fingerprint` 509149196040224372 = **sama dengan run Colab** |
| Rerun 2026-11-26 | success, 81,2 detik; run_type rerun, fingerprint sama |
| Backfill 2026-10-30 | success, 58,5 detik; output ke `processed_backfill/snapshot_date=2026-10-30/`, fingerprint 5652964027706646736 = **sama dengan Uji B Colab** |
| Snapshot 2026-11-27 tanpa raw | `prepare_run` failed (SnapshotDateError), 11 task pipeline upstream_failed, log/alert ERROR tetap ditulis, DAG run failed |
| Fixture kolom DOAJ hilang | `raw_validation` failed (rule "kolom kunci hilang"), turunannya upstream_failed, checksum `processed/` sebelum = sesudah; fixture dihapus, raw kembali sama persis |
| Snapshot baru 2026-11-28 (param kosong) | success: 208 request Crossref (0 gagal), 20.000 artikel, 23.670 jurnal, 3.671 match (18,36%), gate PASS + 2 WARNING (KPW tanpa kurs; `fx_date` 2026-11-27 ≠ 2026-11-28); durasi 1.454,9 detik, bottleneck `extract_crossref` 1.380 detik |
| dashboard.html | dibuat ulang setiap run oleh `build_dashboard`, dibuka langsung di browser |

Run dari raw yang sudah ada butuh ±60–80 detik di laptop, lebih lama daripada ±17 detik di Colab. Penyebabnya belum diukur terpisah; kemungkinan karena data dibaca/ditulis lewat folder Windows yang di-mount ke Docker.

## Keterbatasan

- Airflow hanya jalan selama laptop menyala dan Docker Desktop berjalan. Jadwal bulanan belum bisa disebut "aktif" untuk produksi.
- Versi `requests` mengikuti image Airflow, tidak di-pin ke versi Colab. Provider Google bawaan image butuh `requests>=2.33`. `requests` hanya dipakai untuk HTTP, jadi tidak mengubah hasil olah data.
- Image memakai Python 3.12, sedangkan Colab memakai 3.13. Fingerprint hasil tetap sama (lihat tabel uji).
- Pickle `ctx` antar task hanya cocok untuk satu mesin (LocalExecutor). Kalau memakai beberapa worker, `ctx` perlu disimpan ke storage bersama.
- Pesan error `CROSSREF_EMAIL kosong` masih menyebut "panel Colab" karena berasal dari kode notebook. Di Airflow, isinya diatur lewat `.env`.
- Login `airflow/airflow` adalah default lokal. Jangan dipakai di jaringan publik.
